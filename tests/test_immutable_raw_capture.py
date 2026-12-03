"""The archive must be byte-identical to the HTTP response and ETL read-only."""
import hashlib
import io
import json
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from raw_capture import capture_response, documents_from_hf_raw, fetch_store_raw


class ImmutableRawTests(unittest.TestCase):
    def test_original_response_body_is_preserved_exactly(self):
        original = b'{ "data": { "price": 6000, "name": "\\u5e97" }, "extra": [1, 2]}\n'
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            response = SimpleNamespace(content=original)
            path = capture_response(root, "feed/page-0001-attempt-01-status-200.body", response)
            self.assertEqual(Path(path).read_bytes(), original)
            with self.assertRaises(FileExistsError):
                capture_response(root, "feed/page-0001-attempt-01-status-200.body", response)

    def test_db_conversion_does_not_mutate_archived_response(self):
        original = b'{ "status" : "success", "data": {"title":"Test", "catalogSectionsMap":{}, "price":6000}}\n'
        filename = "stores/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa-attempt-01-status-200.body"
        with tempfile.TemporaryDirectory() as temp:
            archive_path = Path(temp) / "raw.tar.gz"
            with tarfile.open(archive_path, "w:gz") as output:
                info = tarfile.TarInfo(filename)
                info.size = len(original)
                output.addfile(info, io.BytesIO(original))
            record = {
                "complete": True,
                "batch_id": "20261030160101",
                "responses": {filename: hashlib.sha256(original).hexdigest()},
                "stores": [{
                    "store_uuid": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                    "store_url": "https://www.ubereats.com/tw/store/test/id",
                    "response_path": filename,
                    "captured_at": "2026-10-30T16:01:01+08:00",
                    "success": True,
                }]
            }
            fake_document = {"name":"converted"}
            with tarfile.open(archive_path, "r:gz") as src:
                with patch("menu_core.convert_api_data_to_schema", return_value=fake_document), \
                     patch("snapshot_validation.validate_document"):
                    products = documents_from_hf_raw(src, record)
                self.assertEqual(
                    src.extractfile(filename).read(), original)
            self.assertEqual(products[0]["name"], "converted")
            self.assertEqual(products[0]["store_uuid"], record["stores"][0]["store_uuid"])

    def test_parallel_decode_preserves_manifest_order_and_inactive_identity(self):
        import os
        from raw_capture import documents_from_hf_raw
        stores=[];responses={}
        body=b'{"status":"failure","data":{"code":"410"}}'
        buffer=io.BytesIO()
        with tarfile.open(fileobj=buffer,mode="w:gz") as archive:
            for i in (3,1,2):
                sid=f"{i:08x}-0000-4000-8000-000000000000"
                name=f"stores/{sid}.body"
                info=tarfile.TarInfo(name);info.size=len(body)
                archive.addfile(info,io.BytesIO(body))
                responses[name]=hashlib.sha256(body).hexdigest()
                stores.append({"store_uuid":sid,"store_url":"https://www.ubereats.com/tw/store/test/"+sid,
                    "response_path":name,"captured_at":"2026-10-30T16:01:01+08:00",
                    "success":True,"inactive":True})
        manifest={"complete":True,"batch_id":"20261030160101","responses":responses,"stores":stores}
        results=[]
        for workers in ("1","3"):
            with patch.dict(os.environ,{"FR_RAW_DECODE_WORKERS":workers}):
                with tarfile.open(fileobj=io.BytesIO(buffer.getvalue()),mode="r:gz") as archive:
                    docs=documents_from_hf_raw(archive,manifest)
                    results.append([(d["store_uuid"],d["store_id"],d["batch_id"],d["captured_at"]) for d in docs])
        self.assertEqual(results[0],results[1])
        self.assertEqual([r[0] for r in results[1]],[s["store_uuid"] for s in stores])

    def test_bad_source_hash_aborts_db_conversion(self):
        original = b'{"data":{"title":"Example"}}'
        filename = "stores/raw.body"
        with tempfile.TemporaryDirectory() as temp:
            archive_path = Path(temp) / "raw.tar.gz"
            with tarfile.open(archive_path, "w:gz") as output:
                info = tarfile.TarInfo(filename)
                info.size = len(original)
                output.addfile(info, io.BytesIO(original))
            with tarfile.open(archive_path, "r:gz") as src:
                with self.assertRaises(ValueError):
                    documents_from_hf_raw(src, {
                        "complete":True, "responses":{filename:"bad"},
                        "stores":[], "batch_id":"20261030160101",
                    })


class StoreRetryScopeTests(unittest.TestCase):
    STORE = {"store_uuid": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
             "store_url": "https://www.ubereats.com/tw/store/test/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"}

    @staticmethod
    def response(body, status=200):
        return SimpleNamespace(status_code=status,
                               content=json.dumps(body).encode("utf-8"),
                               json=lambda: body)

    def run_capture(self, replies, offsets=None, probe_first=False):
        session = SimpleNamespace()
        calls = []

        def post(url, json, headers, timeout):
            calls.append((url.rsplit("/", 1)[-1],
                          (json.get("pagingInfo") or {}).get("offset")))
            reply = replies.pop(0)
            if isinstance(reply, Exception):
                raise reply
            return reply

        session.post = post
        session.close = lambda: None
        with tempfile.TemporaryDirectory() as temp:
            with patch("raw_capture.requests.Session", return_value=session), \
                 patch("raw_capture.attach_delivery_location", return_value=True), \
                 patch("raw_capture.global_limiter.wait"), \
                 patch("raw_capture.global_limiter.record_success"), \
                 patch("raw_capture.global_limiter.trigger_backoff") as backoff, \
                 patch("raw_capture.time.sleep"):
                result = fetch_store_raw(self.STORE, Path(temp), catalog_options={"probe_first": probe_first})
                files = list(Path(temp).rglob("*.body"))
                if offsets is not None:
                    self.assertEqual([offset for api, offset in calls
                                      if api == "getCatalogPresentationV2"], offsets)
                return result, calls, len(files), backoff.call_count

    def base(self):
        return self.response({"status": "success", "data": {
            "title": "Test store",
            "aisles": {"store": [{"catalogSectionUUID": "parent"}]},
        }})

    def page(self, more=False, offset=0):
        return self.response({"status": "success", "data": {
            "catalog": [{"payload": {"standardItemsPayload": {
                "catalogItems": [{"uuid": "sku-1", "title": "Item", "price": 1000}]
            }}}],
            "pagingInfo": {"hasMore": more, "offset": offset},
        }})

    def test_structural_partition_failure_never_restarts_store(self):
        result, calls, count, _ = self.run_capture(
            [self.base(), self.page(True, 1020)] + [self.base()]*3 + [self.page(True, 1060)], [0, 1000])
        self.assertFalse(result["success"])
        self.assertIn("native subsection UUIDs unavailable", result["error"])
        self.assertEqual(len(calls), 6)
        self.assertEqual(count, 6)
        self.assertNotIn("catalog_complete", result)

    def test_boundary_first_whole_store_capture(self):
        empty = self.response({"status":"success","data":{
            "catalog":None,"pagingInfo":{"hasMore":False}}})
        result,calls,count,_=self.run_capture(
            [self.base(),empty,self.page()], [1000,0], probe_first=True)
        self.assertTrue(result["success"])
        self.assertTrue(result["catalog_complete"])
        self.assertEqual(result["catalog_unique_skus"],1)
        self.assertEqual(len(calls),3)
        self.assertEqual(count,3)

    def test_default_large_store_only_adds_one_whole_store_probe(self):
        # The production entry point must use the original category requests
        # exactly, with only one new whole-store probe before them.
        base = self.response({"status":"success","data":{
            "title":"Test store",
            "aisles":{"store":[{"catalogSectionUUID":"short"},{"catalogSectionUUID":"deep"}]},
            "sections":[{"uuid":"short","subsectionUuids":["unused"]},
                        {"uuid":"deep","subsectionUuids":["child-a"]}]}})
        def page(ids, more=False, offset=None, child=None):
            items=[{"uuid":sku,"title":sku,"price":1000} for sku in ids]
            if child is not None:
                for item in items:item["subsectionUuid"]=child
            return self.response({"status":"success","data":{
                "catalog":[{"payload":{"standardItemsPayload":{"catalogItems":items}}}],
                "pagingInfo":{"hasMore":more,"offset":offset}}})
        short=[page(["short-1"],True,60),page(["short-2"])]
        deep=[page(["deep-1"],True,60,"child-a"),
              page(["deep-2"],True,1020,"child-b")]
        children=[page(["deep-1"]),page(["deep-2"])]
        legacy=[base]+short+deep+children
        probe=page(["deep-2"],True,1060)
        def run(replies, options):
            calls=[]
            session=SimpleNamespace(close=lambda:None)
            def post(url,json,headers,timeout):
                f=json.get("storeFilters") or {}
                calls.append((url.rsplit("/",1)[-1],tuple(f.get("sectionUuids") or []),
                              tuple(f.get("subsectionUuids") or []),
                              (json.get("pagingInfo") or {}).get("offset")))
                return replies.pop(0)
            session.post=post
            with tempfile.TemporaryDirectory() as temp, \\
                    patch("raw_capture.requests.Session",return_value=session), \\
                    patch("raw_capture.attach_delivery_location",return_value=True), \\
                    patch("raw_capture.global_limiter.wait"), \\
                    patch("raw_capture.global_limiter.record_success"):
                result=fetch_store_raw(self.STORE,Path(temp),catalog_options=options)
                self.assertFalse(replies)
                self.assertTrue(result["success"],result.get("error"))
                return result,calls
        old,old_calls=run(list(legacy),{"probe_first":False})
        new,new_calls=run([base,probe]+short+deep+children,None)
        self.assertEqual(new_calls,old_calls[:1]+[
            ("getCatalogPresentationV2",(),(),1000)]+old_calls[1:])
        self.assertEqual(new["catalog_unique_skus"],old["catalog_unique_skus"])
        self.assertEqual(new["catalog_unique_skus"],4)
        self.assertEqual(new["catalog_responses"],old["catalog_responses"])
        self.assertEqual([r["subsections"] for r in new["catalog_section_reports"]],[0,2])

    def test_missing_child_ids_refresh_metadata_without_recrawling_parent(self):
        renewed = self.response({"status": "success", "data": {
            "title": "Test store",
            "aisles": {"store": [{"catalogSectionUUID": "parent"}]},
            "sections": [{"uuid": "parent", "subsectionUuids": ["child"]}],
        }})
        result, calls, count, _ = self.run_capture(
            [self.base(), self.page(True, 1020), renewed, self.page()], [0, 0])
        self.assertTrue(result["success"])
        self.assertTrue(result["catalog_complete"])
        self.assertEqual(len(calls), 4)
        self.assertEqual(count, 4)
        self.assertEqual(result["catalog_section_reports"][0]["mode"],
                         "native_children_before_deep_offset")

    def test_changed_roster_retry_reuses_parent(self):
        changed = self.response({"status": "success", "data": {
            "title":"Test store","aisles":{"store":[{"catalogSectionUUID":"different"}]}
        }})
        renewed = self.response({"status": "success", "data": {
            "title":"Test store","aisles":{"store":[{"catalogSectionUUID":"parent"}]},
            "sections":[{"uuid":"parent","subsectionUuids":["child"]}]
        }})
        result,calls,count,_=self.run_capture(
            [self.base(),self.page(True,1020),changed,renewed,self.page()],[0,0])
        self.assertTrue(result["success"])
        self.assertEqual(count,5)
        self.assertEqual(len(calls),5)

    def test_metadata_refresh_forbidden_is_not_a_verified_partial(self):
        result, calls, count, _ = self.run_capture(
            [self.base(), self.page(True, 1020), self.response({}, 403)], [0])
        self.assertFalse(result["success"])
        self.assertIn("Native metadata refresh HTTP 403", result["error"])
        from catalog_complete import is_recoverable_catalog_failure
        self.assertFalse(is_recoverable_catalog_failure(result["error"]))
        self.assertEqual(len(calls), 3)
        self.assertEqual(count, 3)

    def test_transient_later_page_retries_only_that_page(self):
        from requests import Timeout
        result, calls, count, _ = self.run_capture(
            [self.base(), self.page(True, 60), Timeout("temporary"), self.page()],
            [0, 60, 60])
        self.assertTrue(result["success"])
        self.assertTrue(result["catalog_complete"])
        self.assertEqual(len(calls), 4)
        self.assertEqual(count, 3)

    def test_exhausted_later_page_never_restarts_store(self):
        from requests import Timeout
        result, calls, count, _ = self.run_capture(
            [self.base(), self.page(True, 60)] + [Timeout("persistent")] * 3,
            [0, 60, 60, 60])
        self.assertFalse(result["success"])
        self.assertIn("offset 60 failed", result["error"])
        self.assertEqual(len(calls), 5)
        self.assertEqual(count, 2)
        self.assertNotIn("catalog_complete", result)

    def test_metadata_timeout_can_retry_before_paging(self):
        from requests import Timeout
        result, calls, count, _ = self.run_capture(
            [Timeout("metadata"), self.base(), self.page()], [0])
        self.assertTrue(result["success"])
        self.assertEqual(len(calls), 3)
        self.assertEqual(count, 2)

    def test_metadata_429_still_backs_off_and_retries(self):
        result, calls, count, backoffs = self.run_capture(
            [self.response({"error": "rate limited"}, 429), self.base(), self.page()],
            [0])
        self.assertTrue(result["success"])
        self.assertEqual(len(calls), 3)
        self.assertEqual(count, 3)
        self.assertEqual(backoffs, 1)


if __name__ == "__main__":
    unittest.main()
