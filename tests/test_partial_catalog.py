"""Shared FR/FRT bounded catalog and lifecycle regressions (no live network)."""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from catalog_complete import capture_catalog, NativeMetadataUnavailable, _AccessRejected

class Response:
    status_code = 200
    headers = {}
    def __init__(self, items, more, nxt):
        self.obj = {"status":"success","data":{"catalog":[{"payload":{"standardItemsPayload":{"catalogItems":[{"uuid":i} for i in items]}}}] if items else None,"pagingInfo":{"hasMore":more,"offset":nxt}}}
    def json(self): return self.obj

class PartialCatalogTests(unittest.TestCase):
    def test_leaf_boundary_and_other_category(self):
        calls = []
        class Session:
            def post(self, url, json, headers, timeout):
                off = json["pagingInfo"]["offset"]
                section = (json["storeFilters"]["sectionUuids"] or [None])[0]
                calls.append((section,off))
                assert off <= 1000
                if section is None: return Response(["probe"],False,None)
                if section == "leaf": return Response(["p"+str(off)],True,1000 if off==0 else 1060)
                return Response(["other"],False,None)
        base={"aisles":{"s":[{"catalogSectionUUID":"leaf"},{"catalogSectionUUID":"other"}]}}
        with tempfile.TemporaryDirectory() as tmp, patch("catalog_complete.global_limiter.wait"), patch("catalog_complete.global_limiter.record_success"):
            result=capture_catalog(Session(),"store",base,Path(tmp),{},lambda *args:None,probe_first=True)
        self.assertFalse(result["catalog_complete"])
        self.assertTrue(result["catalog_partial"])
        self.assertEqual(set(result["catalog_partial_reasons"]),{"deep_offset_boundary","whole_store_sku_union"})
        self.assertEqual(result["catalog_unique_skus"],4)
        self.assertIn(("leaf",1000),calls)
        self.assertIn(("other",0),calls)

class PartialLifecycleTests(unittest.TestCase):
    def test_observed_updates_missing_preserved_then_full_can_count_missing(self):
        import sqlite3
        sys.path.insert(0,str(ROOT/"tests"))
        from test_packed_updates import document,apply_snapshot
        sid="11111111-1111-4111-8111-111111111111"
        a="22222222-2222-4222-8222-222222222222"
        b="33333333-3333-4333-8333-333333333333"
        db=sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.row_factory=sqlite3.Row
        apply_snapshot(db,[document(sid,[a,b])],"20261201063000")
        old=dict(db.execute("SELECT * FROM products WHERE product_uuid=?",(b,)).fetchone())
        for day in (2,3,4):
            doc=document(sid,[a]);doc["catalog_partial"]=True
            apply_snapshot(db,[doc],f"202612{day:02d}063000")
        self.assertEqual(dict(db.execute("SELECT * FROM products WHERE product_uuid=?",(b,)).fetchone()),old)
        self.assertTrue(db.execute("SELECT last_seen FROM products WHERE product_uuid=?",(a,)).fetchone()[0].startswith("2026-12-04"))
        apply_snapshot(db,[document(sid,[a])],"20261205063000")
        self.assertEqual(db.execute("SELECT missing_streak FROM products WHERE product_uuid=?",(b,)).fetchone()[0],1)

class MetadataUnionTests(unittest.TestCase):
    @staticmethod
    def base(*roots, children=None, incomplete=False):
        return {"aisles":{"s":[{"catalogSectionUUID":r} for r in roots]},
                "sections":[{"uuid":r,"subsectionUuids":ids} for r,ids in (children or {}).items()],
                "catalogSectionPagingInfo":{"hasMore":incomplete}}

    def capture(self, base, replies, refresh=None):
        calls=[]
        class Session:
            def post(self, url, json, headers, timeout):
                filters=json["storeFilters"]
                key=((filters["sectionUuids"] or [None])[0],
                     (filters["subsectionUuids"] or [None])[0],json["pagingInfo"]["offset"])
                calls.append(key)
                if key not in replies: raise AssertionError(f"Unexpected request {key}")
                return Response(*replies[key])
        paths=[]
        with tempfile.TemporaryDirectory() as tmp, patch("catalog_complete.global_limiter.wait"), patch("catalog_complete.global_limiter.record_success"):
            result=capture_catalog(Session(),"store",base,Path(tmp),{},lambda root,path,response: paths.append(path),
                probe_first=True,refresh_native_metadata=refresh)
        self.assertEqual(len(paths),len(set(paths)))
        self.assertEqual(len(calls),len(set(calls)))
        self.assertTrue(all(k[2]<=1000 for k in calls))
        return result,calls

    def test_invalid_metadata_retains_parent_and_other_roots(self):
        from unittest.mock import Mock
        refresh=Mock(side_effect=NativeMetadataUnavailable("invalid refresh"))
        result,calls=self.capture(self.base("a","b"),{
            (None,None,1000):(["probe"],True,1060),
            ("a",None,0):(["a0"],True,1020),
            ("a",None,1000):(["a1000"],True,1060),
            ("b",None,0):(["b0","probe"],False,None),
        },refresh)
        self.assertEqual(refresh.call_count,3)
        self.assertEqual(result["catalog_unique_skus"],4)
        self.assertFalse(result["catalog_complete"])
        self.assertIn("metadata_refresh_unavailable",result["catalog_partial_reasons"])
        self.assertIn(("b",None,0),calls)

    def test_metadata_union_captures_new_roots_and_children_once(self):
        from unittest.mock import Mock
        refresh=Mock(return_value=self.base("a","b","d",children={"a":["ac"],"b":["bc"]}))
        result,calls=self.capture(self.base("b","a","c"),{
            (None,None,1000):(["probe"],True,1060),
            ("b",None,0):(["b0"],False,None),
            ("a",None,0):(["a0"],True,1020),
            (None,"ac",0):(["a0","a1"],False,None),
            ("c",None,0):(["c0"],False,None),
            ("d",None,0):(["d0","probe"],False,None),
            (None,"bc",0):(["b0","b1"],False,None),
        },refresh)
        self.assertEqual(refresh.call_count,1)
        self.assertEqual(result["catalog_unique_skus"],7)
        self.assertFalse(result["catalog_complete"])
        self.assertIn("metadata_roster_union",result["catalog_partial_reasons"])
        self.assertIn(("c",None,0),calls)
        self.assertIn(("d",None,0),calls)
        self.assertIn((None,"bc",0),calls)

    def test_missing_or_incomplete_roster_falls_back_to_whole(self):
        for base in (self.base(),self.base("a",incomplete=True)):
            with self.subTest(base=base):
                result,calls=self.capture(base,{
                    (None,None,1000):(["probe","last"],True,1060),
                    (None,None,0):(["first"],True,960),
                    (None,None,960):(["before","probe"],True,1020),
                })
                self.assertEqual(result["catalog_unique_skus"],4)
                self.assertFalse(result["catalog_complete"])
                self.assertIn("metadata_roster_incomplete",result["catalog_partial_reasons"])
                self.assertEqual(calls,[(None,None,1000),(None,None,0),(None,None,960)])

    def test_metadata_access_denial_is_not_ignored(self):
        from unittest.mock import Mock
        refresh=Mock(side_effect=_AccessRejected("metadata access rejected"))
        with self.assertRaisesRegex(_AccessRejected,"access rejected"):
            self.capture(self.base("a"),{
                (None,None,1000):(["probe"],True,1060),
                ("a",None,0):(["a0"],True,1020),
            },refresh)
        self.assertEqual(refresh.call_count,1)

    def test_normal_store_does_not_refresh_metadata(self):
        from unittest.mock import Mock
        refresh=Mock(side_effect=AssertionError("unnecessary refresh"))
        result,calls=self.capture(self.base("a"),{
            (None,None,1000):([],False,None),
            (None,None,0):(["one"],False,None),
        },refresh)
        self.assertTrue(result["catalog_complete"])
        self.assertEqual(refresh.call_count,0)

if __name__=="__main__": unittest.main()
