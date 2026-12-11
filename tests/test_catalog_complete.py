"""Contract: never publish a partial store menu, and keep raw catalog bodies immutable."""
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from catalog_complete import capture_catalog, merge_catalog_pages, is_recoverable_catalog_failure, _subsections_for
from menu_core import convert_api_data_to_schema
from verified_prices import quote_from_native_item


def sample_item(uuid, title, price):
    return {"uuid":uuid,"title":title,"price":price,
            "catalogItemAnalyticsData":{"promoType":"MULTI_SKU_FLAT"},
            "itemLevelPromotion":{"type":"multiSKUFlatPromotion","multiSKUFlatPromotion":{"promotionUuid":"cart-only"}},
            "itemThumbnailElements":[{"payload":{"labelPayload":{"label":{
                "richTextElements":[{"text":{"text":{"text":"NT$259"},
                    "predefinedDecorations":None}},
                    {"text":{"text":{"text":"NT$309"},
                    "predefinedDecorations":["STRIKE_THROUGH"]}}]}}}}]}


class Response:
    status_code = 200
    def __init__(self, obj):
        self.obj = obj
        self.content = json.dumps(obj, ensure_ascii=False).encode()
    def json(self):
        return self.obj


class Session:
    def __init__(self):
        self.offsets = []
    def post(self, url, json, headers, timeout):
        offset = json["pagingInfo"]["offset"]
        self.offsets.append(offset)
        if offset == 0:
            item = sample_item("first", "Häagen-Dazs 草莓冰淇淋", 25900)
        elif offset == 60:
            item = sample_item("second", "Häagen-Dazs 咖啡冰淇淋", 25900)
        else:
            raise ValueError("Unexpected page")
        return Response({"status":"success","data":{
            "catalog":[{"payload":{"standardItemsPayload":{
                "title":{"text":"哈根達斯"},"catalogItems":[item]}}}],
            "pagingInfo":{"hasMore":offset==0,"offset":60 if offset==0 else 120}}})


class CatalogCompleteness(unittest.TestCase):
    def test_grouped_categories_one_body_and_identical_items(self):
        sid = "store"
        base={"aisles":{"catalog":[{"catalogSectionUUID":x} for x in ("a","b","c","d")]}}
        class GroupSession:
            def __init__(self, bad=False):
                self.calls=[];self.bad=bad
            def post(self,url,json,headers,timeout):
                ids=json["storeFilters"]["sectionUuids"];self.calls.append(ids)
                # Live 2026-12-03: multi-section request may return only its first category with hasMore=false.
                actual=ids[:1] if self.bad and len(ids)>1 else ids
                return Response({"status":"success","data":{"catalog":[
                    {"catalogSectionUUID":x,"payload":{"standardItemsPayload":{"catalogItems":[
                        sample_item(x,"Item "+x,25900)]}}} for x in actual],
                    "pagingInfo":{"hasMore":False,"offset":len(actual)}}})
        def run(grouped,bad=False):
            session=GroupSession(bad);saved={}
            result=capture_catalog(session,sid,base,Path("."),{},lambda root,name,response:saved.update({name:response.obj}),grouped_catalog=grouped)
            bodies=[saved[row["path"]] for row in result["catalog_responses"]]
            items=[item for group in merge_catalog_pages(base,bodies)["catalogSectionsMap"]["v2_catalog"]
                   for item in group["payload"]["standardItemsPayload"]["catalogItems"]]
            return session.calls,result,items
        single_calls,single,expected=run(False)
        calls,result,items=run(True)
        self.assertEqual(len(single_calls),4)
        self.assertEqual(calls,[["a","b","c","d"]])
        self.assertEqual(len(result["catalog_responses"]),1)
        self.assertEqual(result["catalog_sections_finished"],4)
        self.assertEqual(result["catalog_item_occurrences"],4)
        self.assertEqual(items,expected)
        fallback_calls,fallback,items=run(True,True)
        self.assertEqual(len(fallback_calls),5)
        self.assertEqual(len(fallback["catalog_responses"]),4)
        self.assertEqual(items,expected)

    def test_native_aisles_can_recover_explicit_subsections(self):
        raw = {
            "sections": [{"uuid": "other", "subsectionUuids": ["wrong"]}],
            "aisles": {"main": [
                {"catalogSectionUUID": "parent", "subsectionUuids": ["child-a", "child-b"]},
                {"catalogSectionUUID": "parent", "subsectionUuids": ["child-a", "parent"]},
                {"catalogSectionUUID": "else", "subsectionUuids": ["wrong"]},
            ]}
        }
        self.assertEqual(_subsections_for(raw, "parent"), ["child-a", "child-b"])
        self.assertEqual(_subsections_for(raw, "unknown"), [])

    def test_scoped_native_section_map_recovers_explicit_children(self):
        data = {"catalogSectionsMap": {"parent": [{"payload": {"standardItemsPayload": {
            "subsectionUuids": ["child-a", "parent", "child-b"]}}}],
            "unrelated": [{"subsectionUuids": ["wrong"]}]}}
        self.assertEqual(_subsections_for(data,"parent"), ["child-a","child-b"])
        self.assertEqual(_subsections_for(data,"missing"), [])

    def test_partial_raw_only_allows_deterministic_catalog_gaps(self):
        for error in (
            "RuntimeError: native code 500",
            "Subsections for abc omitted 2 previously seen native parent SKUs",
            "Catalog abc reached deep-offset boundary; native subsection UUIDs unavailable, refusing partial menu",
        ):
            self.assertTrue(is_recoverable_catalog_failure(error), error)
        for error in (
            "HTTP 403 forbidden", "getStoreV1 timed out", "HTTP 429",
            "Missing delivery coordinate", "Catalog native subsection cycle",
            "invalid JSON", None, "",
        ):
            self.assertFalse(is_recoverable_catalog_failure(error), error)

    def test_section_concurrency_is_workload_bounded_not_hard_capped(self):
        empty = capture_catalog(Session(), "store", {"aisles": {}},
                                Path("."), {}, lambda *args: None, section_workers=128)
        self.assertTrue(empty["catalog_complete"])
        with self.assertRaises(ValueError):
            capture_catalog(Session(), "store", {"aisles": {}},
                            Path("."), {}, lambda *args: None, section_workers=0)

    def test_collect_two_pages_and_merge(self):
        sid = "d2e50ee1-69da-5eff-95f0-eb0dbaeb9e42"
        data = {"title":"北投店","catalogSectionsMap":{}, "aisles":{sid:[
            {"catalogSectionUUID":"brand-category"}]}}
        session = Session()
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def capture(directory,name,response):
                out=directory/name
                out.parent.mkdir(parents=True,exist_ok=True)
                out.write_bytes(response.content)
            metadata = capture_catalog(session,sid,data,root,{},capture)
            self.assertTrue(metadata["catalog_complete"])
            self.assertEqual(session.offsets,[0,60])
            self.assertEqual(metadata["catalog_item_occurrences"],2)
            raw=[json.loads((root/p["path"]).read_text()) for p in metadata["catalog_responses"]]
            doc=convert_api_data_to_schema(merge_catalog_pages(data,raw),"https://example.com/store")
            names=[p["name"] for s in doc["hasMenu"]["hasMenuSection"] for p in s["hasMenuItem"]]
            self.assertEqual(len(names),2)
            self.assertTrue(all("Häagen-Dazs" in n for n in names))
            quotes=[p["verified_price"] for s in doc["hasMenu"]["hasMenuSection"] for p in s["hasMenuItem"]]
            self.assertTrue(all(q["status"]=="VERIFIED_MENU" for q in quotes))
            self.assertTrue(all(q["kind"]=="DIRECT_DISCOUNT" for q in quotes))
            self.assertEqual(quotes[0]["original_total_cents"],30900)
            self.assertEqual(quotes[0]["payable_total_cents"],25900)

    def test_no_pagination_metadata_rejected(self):
        class BadSession(Session):
            def post(self,url,json,headers,timeout):
                return Response({"data":{"catalog":[]}})
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(RuntimeError):
                capture_catalog(BadSession(),"uuid",{"aisles":{"uuid":[{"catalogSectionUUID":"s"}]}},
                                Path(tmp),{},lambda root,path,resp:None)

    def test_outer_store_retries_preserve_separate_immutable_page_files(self):
        sid = "d2e50ee1-69da-5eff-95f0-eb0dbaeb9e42"
        initial = {"title":"北投店", "catalogSectionsMap":{}, "aisles": {
            sid:[{"catalogSectionUUID":"brand-category"}]}}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def save(directory, name, response):
                target = directory / name
                target.parent.mkdir(parents=True, exist_ok=True)
                if target.exists():
                    raise FileExistsError(name)
                target.write_bytes(response.content)
            first = capture_catalog(Session(), sid, initial, root, {}, save, store_attempt=1)
            second = capture_catalog(Session(), sid, initial, root, {}, save, store_attempt=2)
            first_paths = {x["path"] for x in first["catalog_responses"]}
            second_paths = {x["path"] for x in second["catalog_responses"]}
            self.assertTrue(first_paths.isdisjoint(second_paths))
            self.assertEqual(len(list(root.rglob("*.body"))), 4)

    def test_uber_null_terminal_page_is_valid_and_preserved_raw(self):
        # Real HF batch 20261109105106: three stores returned HTTP 200,
        # data.catalog=null, pagingInfo={"hasMore":false} on final page.
        sid = "a0b09a3a-4271-5a38-a5eb-fa53a160c51c"
        data = {"title":"test","aisles":{"0":[{"catalogSectionUUID":"section"}]}}
        class FinalPageSession(Session):
            def post(self, url, json, headers, timeout):
                offset=json["pagingInfo"]["offset"]
                self.offsets.append(offset)
                if offset == 0:
                    return Response({"data":{"catalog":[{
                        "payload":{"standardItemsPayload":{"catalogItems":[sample_item(
                            "kept", "Häagen-Dazs 草莓冰淇淋", 25900)]}}}],
                        "pagingInfo":{"hasMore":True,"offset":60}}})
                return Response({"data":{"catalog":None,
                    "pagingInfo":{"hasMore":False}}})
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            session=FinalPageSession()
            def save(directory,name,response):
                path=directory/name
                path.parent.mkdir(parents=True,exist_ok=True)
                path.write_bytes(response.content)
            out=capture_catalog(session,sid,data,root,{},save)
            self.assertEqual(session.offsets,[0,60])
            self.assertEqual(len(out["catalog_responses"]),2)
            self.assertEqual(out["catalog_item_occurrences"],1)
            self.assertTrue(out["catalog_complete"])
            native=[json.loads((root/x["path"]).read_bytes()) for x in out["catalog_responses"]]
            doc=merge_catalog_pages({"catalogSectionsMap":{}},native)
            self.assertEqual(len(doc["catalogSectionsMap"]["v2_catalog"]),1)
            self.assertIsNone(native[1]["data"]["catalog"])

    def test_uber_null_intermediate_page_advances_offset(self):
        # Real HF batch 20261109105106: one store returned catalog=null
        # while pagingInfo.hasMore=true and offset advanced to 420.
        sid="f552a70c-1d18-5b45-b037-4d9d592d9f06"
        class GapSession(Session):
            def post(self,url,json,headers,timeout):
                off=json["pagingInfo"]["offset"]
                self.offsets.append(off)
                if off==0:
                    return Response({"data":{"catalog":[{
                        "payload":{"standardItemsPayload":{"catalogItems":[sample_item(
                            "one","test item",2500)]}}}],
                        "pagingInfo":{"hasMore":True,"offset":60}}})
                if off==60:
                    return Response({"data":{"catalog":None,
                        "pagingInfo":{"hasMore":True,"offset":120}}})
                return Response({"data":{"catalog":None,
                    "pagingInfo":{"hasMore":False}}})
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def save(directory,name,response):
                path=directory/name
                path.parent.mkdir(parents=True,exist_ok=True)
                path.write_bytes(response.content)
            session=GapSession()
            result=capture_catalog(session,sid,
                {"aisles":{"0":[{"catalogSectionUUID":"section"}]}},
                root,{},save)
            self.assertEqual(session.offsets,[0,60,120])
            self.assertEqual([p["item_count"] for p in result["catalog_responses"]],[1,0,0])
            self.assertTrue(result["catalog_complete"])

    def test_invalid_null_paging_still_fails_closed(self):
        class BadNullSession(Session):
            def post(self,url,json,headers,timeout):
                return Response({"data":{"catalog":None,
                    "pagingInfo":{"hasMore":True,"offset":0}}})
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                capture_catalog(BadNullSession(),"uuid",
                    {"aisles":{"0":[{"catalogSectionUUID":"section"}]}},
                    Path(tmp),{},lambda a,b,c:None)

    def test_no_sections_does_not_erase_real_store_menu(self):
        data={"title":"Small cafe","catalogSectionsMap":{"a":[{"payload":{
            "standardItemsPayload":{"title":{"text":"drinks"},"catalogItems":[
                {"uuid":"x","title":"Coffee","price":6000}]}}}]}}
        with tempfile.TemporaryDirectory() as tmp:
            meta=capture_catalog(Session(),"uuid",data,Path(tmp),{},lambda a,b,c:None)
        self.assertTrue(meta["catalog_complete"])
        self.assertEqual(meta["catalog_responses"],[])
        self.assertEqual(merge_catalog_pages(data,[]),data)


    def test_distinct_catalog_categories_each_start_at_zero(self):
        """Grouped category requests may truncate; each category is independent."""
        sid="a4e2201d-5fc7-5a10-a41a-dfe58975a7a7"
        initial={"catalogSectionsMap":{},"aisles":{"cat":[
            {"catalogSectionUUID":"fresh"},
            {"catalogSectionUUID":"snacks"}]}}
        class CategorySession:
            def __init__(self):
                self.calls=[]
            def post(self,url,json,headers,timeout):
                cat=json["storeFilters"]["sectionUuids"]
                off=json["pagingInfo"]["offset"]
                self.calls.append((cat[0],off))
                self_item=sample_item(cat[0],cat[0]+"-product",20000)
                return Response({"data":{"catalog":[{
                    "payload":{"standardItemsPayload":{"catalogItems":[self_item]}}}],
                    "pagingInfo":{"hasMore":False}}})
        session=CategorySession()
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def save(directory,name,response):
                out=directory/name
                out.parent.mkdir(parents=True,exist_ok=True)
                out.write_bytes(response.content)
            meta=capture_catalog(session,sid,initial,root,{},save)
            self.assertEqual(session.calls,[("fresh",0),("snacks",0)])
            self.assertEqual(meta["catalog_sections_finished"],2)
            self.assertEqual(len(meta["catalog_responses"]),2)
            self.assertEqual(len({x["path"] for x in meta["catalog_responses"]}),2)
            pages=[json.loads((root/x["path"]).read_bytes())
                   for x in meta["catalog_responses"]]
            merged=merge_catalog_pages(initial,pages)
            names=[x["title"]
                   for group in merged["catalogSectionsMap"]["v2_catalog"]
                   for x in group["payload"]["standardItemsPayload"]["catalogItems"]]
            self.assertEqual(set(names),{"fresh-product","snacks-product"})

    def test_failing_later_category_does_not_report_complete(self):
        sid="a4e2201d-5fc7-5a10-a41a-dfe58975a7a7"
        base={"catalogSectionsMap":{},"aisles":{"cat":[
            {"catalogSectionUUID":"fresh"},{"catalogSectionUUID":"snacks"}]}}
        class MixedSession:
            def post(self,url,json,headers,timeout):
                cat=json["storeFilters"]["sectionUuids"][0]
                if cat=="snacks":
                    return Response({"data":{"catalog":[]}})
                return Response({"data":{"catalog":[{
                    "payload":{"standardItemsPayload":{
                        "catalogItems":[sample_item("fresh-1","Fresh",10000)]}}}],
                    "pagingInfo":{"hasMore":False}}})
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            with self.assertRaises(RuntimeError):
                capture_catalog(MixedSession(),sid,base,root,{},lambda a,b,c:None)


    def test_deep_offset_failure_recovers_native_subsections_only(self):
        base={"aisles":{"store":[{"catalogSectionUUID":"parent"}]},
              "sections":[{"uuid":"parent","subsectionUuids":["child-a","child-b"]}],
              "catalogSectionsMap":{}}
        class FakeSession:
            def __init__(self):
                self.calls=[]
            def post(self,url,json,headers,timeout):
                sf=json["storeFilters"]
                sub=(sf["subsectionUuids"] or [None])[0]
                off=json["pagingInfo"]["offset"]
                self.calls.append((sub,off))
                if sub is None and off==1020:
                    return Response({"status":"failure","data":{"code":500,
                        "message":"status code error"}})
                if sub is None:
                    return Response({"status":"success","data":{"catalog":[{
                        "payload":{"standardItemsPayload":{"catalogItems":[
                            sample_item("old","Seen in parent",10000)]}}}],
                        "pagingInfo":{"hasMore":True,"offset":1020}}})
                items = ([sample_item("old","Seen in parent",10000)] if sub=="child-a"
                         else [sample_item("new","Only in child",20000)])
                return Response({"status":"success","data":{"catalog":[{
                    "payload":{"standardItemsPayload":{"catalogItems":items}}}],
                    "pagingInfo":{"hasMore":False}}})
        session=FakeSession()
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def save(directory,name,response):
                path=directory/name
                path.parent.mkdir(parents=True,exist_ok=True)
                path.write_bytes(response.content)
            out=capture_catalog(session,"store",base,root,{},save)
            self.assertTrue(out["catalog_complete"])
            self.assertEqual(out["catalog_section_reports"][0]["mode"],
                             "native_children_before_deep_offset")
            self.assertEqual([x["subsection_uuid"]
                              for x in out["catalog_responses"]],
                             ["child-a","child-b"])
            self.assertEqual(session.calls,[
                (None,0),("child-a",0),("child-b",0)])
            self.assertEqual(len(list(root.rglob("*.body"))),3)
            pages=[json.loads((root/x["path"]).read_bytes())
                   for x in out["catalog_responses"]]
            self.assertEqual(_item_ids(merge_catalog_pages(base,pages)),
                             {"old","new"})

    def test_subsection_only_filter_recovers_native_parent_skus(self):
        """Real 2026-11-11 API: parent+child may return an empty catalog.

        Child-only (sectionUuids=null) is the verified productive request.
        Never mark an empty combined-filter response as a complete menu.
        """
        base = {
            "aisles": {"store": [{"catalogSectionUUID": "parent"}]},
            "sections": [{"uuid": "parent", "subsectionUuids": ["child-a"]}],
            "catalogSectionsMap": {},
        }
        class FilterSensitiveSession:
            def __init__(self):
                self.filters = []
            def post(self, url, json, headers, timeout):
                filt = json["storeFilters"]
                self.filters.append((filt["sectionUuids"], filt["subsectionUuids"],
                                     json["pagingInfo"]["offset"]))
                if filt["subsectionUuids"]:
                    items = ([sample_item("already-seen", "Retained", 9000),
                              sample_item("new-native", "Recovered", 11000)]
                             if filt["sectionUuids"] is None else [])
                    return Response({"status": "success", "data": {
                        "catalog": [{"payload": {"standardItemsPayload": {
                            "catalogItems": items}}}],
                        "pagingInfo": {"hasMore": False}}})
                if json["pagingInfo"]["offset"] >= 1020:
                    return Response({"status": "failure",
                                     "data": {"code": 500, "message": "status code error"}})
                return Response({"status": "success", "data": {
                    "catalog": [{"payload": {"standardItemsPayload": {
                        "catalogItems": [sample_item("already-seen", "Seen", 9000)]}}}],
                    "pagingInfo": {"hasMore": True, "offset": 1020}}})
        session = FilterSensitiveSession()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def save(directory, name, response):
                p = directory / name
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(response.content)
            out = capture_catalog(session, "store", base, root, {}, save)
            self.assertTrue(out["catalog_complete"])
            self.assertEqual(out["catalog_item_occurrences"], 2)
            self.assertIn((None, ["child-a"], 0), session.filters)
            self.assertNotIn((["parent"], ["child-a"], 0), session.filters)

    def test_deep_offset_fails_closed_without_subcategories(self):
        base={"aisles":{"store":[{"catalogSectionUUID":"parent"}]}}
        class FakeSession:
            def post(self,url,json,headers,timeout):
                off=json["pagingInfo"]["offset"]
                if off:
                    return Response({"status":"failure","data":{
                        "code":500,"message":"status code error"}})
                return Response({"status":"success","data":{"catalog":[{
                    "payload":{"standardItemsPayload":{
                        "catalogItems":[sample_item("old","Seen",10000)]}}}],
                    "pagingInfo":{"hasMore":True,"offset":1020}}})
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def save(directory,name,response):
                path=directory/name
                path.parent.mkdir(parents=True,exist_ok=True)
                path.write_bytes(response.content)
            with self.assertRaisesRegex(RuntimeError,"native subsection UUIDs unavailable"):
                capture_catalog(FakeSession(),"store",base,root,{},save)



    def test_string_500_deep_offset_uses_native_subsections(self):
        """Regression: 2026-11-12 run #397 failed at offset 1020 and never fell back."""
        base = {"aisles": {"s": [{"catalogSectionUUID": "parent"}]},
                "sections": [{"uuid": "parent", "subsectionUuids": ["child"]}]}
        class Session:
            def __init__(self):
                self.calls = []
            def post(self, url, json, headers, timeout):
                child = (json["storeFilters"]["subsectionUuids"] or [None])[0]
                offset = json["pagingInfo"]["offset"]
                self.calls.append((child, offset))
                if child is None and offset >= 1020:
                    return Response({"status": "failure",
                                     "data": {"code": "500", "message": "internal error"}})
                return Response({"status": "success", "data": {
                    "catalog": [{"payload": {"standardItemsPayload": {"catalogItems": [
                        sample_item("sku", "Product", 9900)]}}}],
                    "pagingInfo": {"hasMore": child is None,
                                   "offset": 1020 if child is None else 0}}})
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            def save(directory, name, response):
                file = directory / name
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(response.content)
            session = Session()
            meta = capture_catalog(session, "store", base, root, {}, save)
            self.assertTrue(meta["catalog_complete"])
            self.assertEqual(meta["catalog_section_reports"][0]["mode"],
                             "native_children_before_deep_offset")
            self.assertEqual(session.calls, [(None, 0), ("child", 0)])



    def test_missing_child_skus_must_fail_closed_without_offset_1020(self):
        base = {"aisles": {"s": [{"catalogSectionUUID": "parent"}]},
                "sections": [{"uuid": "parent", "subsectionUuids": ["child"]}]}
        class Session:
            def __init__(self):
                self.calls = []
            def post(self, url, json, headers, timeout):
                child = (json["storeFilters"]["subsectionUuids"] or [None])[0]
                offset = json["pagingInfo"]["offset"]
                self.calls.append((child, offset))
                if offset >= 1000:
                    raise AssertionError("Should never request offset >= 1000")
                item = sample_item("parent-only" if child is None else "child-only",
                                   "Verified item", 1000)
                return Response({"data": {"catalog": [{
                    "payload": {"standardItemsPayload": {"catalogItems": [item]}}}],
                    "pagingInfo": {"hasMore": child is None,
                                   "offset": 1020 if child is None else 0}}})
        session = Session()
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, "omitted 1"):
                capture_catalog(session, "store", base, Path(tmp), {},
                                lambda root, path, resp: None)
        self.assertEqual(session.calls, [(None, 0), ("child", 0)])

    def test_nested_native_children_avoid_deep_offsets(self):
        base = {"aisles": {"s": [{"catalogSectionUUID": "parent"}]},
                "sections": [{"uuid": "parent", "subsectionUuids": ["child"]},
                             {"uuid": "child", "subsectionUuids": ["grandchild"]}]}
        class Session:
            def __init__(self):
                self.calls = []
            def post(self, url, json, headers, timeout):
                part = (json["storeFilters"]["subsectionUuids"] or ["parent"])[0]
                offset = json["pagingInfo"]["offset"]
                self.calls.append((part, offset))
                if offset >= 1000:
                    raise AssertionError("Should never request >= 1000")
                return Response({"data": {"catalog": [{
                    "payload": {"standardItemsPayload": {"catalogItems": [
                        sample_item("common", "Common", 1000)]}}}],
                    "pagingInfo": {"hasMore": part != "grandchild",
                                   "offset": 1020 if part != "grandchild" else 0}}})
        with tempfile.TemporaryDirectory() as tmp:
            session = Session()
            out = capture_catalog(session, "store", base, Path(tmp), {},
                                  lambda root, path, resp: None)
        self.assertTrue(out["catalog_complete"])
        self.assertEqual(session.calls,
                         [("parent", 0), ("child", 0), ("grandchild", 0)])


    def test_native_item_subsections_when_store_sections_omit_parent(self):
        """Real Jinji #431347: aisles has section, getStoreV1.sections omits it."""
        parent = "parent"
        child = "native-child"
        base = {"aisles": {"store": [{"catalogSectionUUID": parent}]},
                "sections": [], "catalogSectionsMap": {}}
        class ItemSourcedSession:
            def __init__(self):
                self.calls = []
            def post(self, url, json, headers, timeout):
                section = (json["storeFilters"]["sectionUuids"] or [None])[0]
                subsection = (json["storeFilters"]["subsectionUuids"] or [None])[0]
                offset = json["pagingInfo"]["offset"]
                self.calls.append((section, subsection, offset))
                if offset >= 1000:
                    raise AssertionError("Forbidden deep offset request")
                if subsection == child:
                    ids, more = [("seen", child), ("new", child)], False
                else:
                    ids, more = [("seen", child)], True
                entries = [{
                    "catalogSectionUUID": child,
                    "payload": {"standardItemsPayload": {"catalogItems": [
                        {**sample_item(sid, sid, 10000), "subsectionUuid": sub}
                        for sid, sub in ids]}}}]
                return Response({"data": {
                    "catalog": entries,
                    "pagingInfo": {"hasMore": more, "offset": 1020 if more else 0}}})
        session = ItemSourcedSession()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def save(directory, name, response):
                file = directory / name
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(response.content)
            meta = capture_catalog(session, "store", base, root, {}, save)
            self.assertTrue(meta["catalog_complete"])
            self.assertEqual(meta["catalog_section_reports"][0]["mode"],
                             "native_children_before_deep_offset")
            self.assertEqual(session.calls,
                             [("parent", None, 0), (None, child, 0)])
            raw = [json.loads((root/p["path"]).read_bytes())
                   for p in meta["catalog_responses"]]
            self.assertEqual(_item_ids(merge_catalog_pages(base, raw)),
                             {"seen", "new"})

    def test_item_sourced_children_missing_parent_skus_still_rejected(self):
        """A real native child UUID does not justify hiding missing parent SKUs."""
        parent = "parent"
        child = "native-child"
        base = {"aisles": {"store": [{"catalogSectionUUID": parent}]},
                "sections": []}
        class BadPartition:
            def post(self, url, json, headers, timeout):
                subsection = (json["storeFilters"]["subsectionUuids"] or [None])[0]
                if subsection == child:
                    ids, more = ["other"], False
                else:
                    ids, more = ["parent-only"], True
                items = [{**sample_item(sid, sid, 10000),
                          "subsectionUuid": child} for sid in ids]
                return Response({"data": {
                    "catalog": [{
                        "catalogSectionUUID": child,
                        "payload": {"standardItemsPayload": {"catalogItems": items}}}],
                    "pagingInfo": {"hasMore": more, "offset": 1020 if more else 0}}})
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, "omitted 1"):
                capture_catalog(BadPartition(), "store", base, Path(tmp), {},
                                lambda directory, name, response: None)


    def test_incomplete_store_child_list_recovers_extra_real_item_subsection(self):
        """A truncated getStoreV1 child list must not discard legitimate SKU groups."""
        base = {"aisles": {"store": [{"catalogSectionUUID": "parent"}]},
                "sections": [{"uuid": "parent", "subsectionUuids": ["child-a"]}],
                "catalogSectionsMap": {}}
        class SessionWithOmittedChild:
            def __init__(self):
                self.calls = []
            def post(self, url, json, headers, timeout):
                child = (json["storeFilters"]["subsectionUuids"] or [None])[0]
                off = json["pagingInfo"]["offset"]
                self.calls.append((child,off))
                if off >= 1000:
                    raise AssertionError("No deep page may be requested")
                if child == "child-a":
                    values, more = [("a", "child-a")], False
                elif child == "child-b":
                    values, more = [("b", "child-b")], False
                else:
                    values, more = [("a", "child-a"), ("b", "child-b")], True
                groups = [{"catalogSectionUUID": subsection, "payload": {
                    "standardItemsPayload": {"catalogItems": [
                        {**sample_item(sku, sku, 10000),
                         "subsectionUuid": subsection}]}}}
                    for sku, subsection in values]
                return Response({"status": "success", "data": {
                    "catalog": groups,
                    "pagingInfo": {"hasMore": more, "offset": 1020 if more else 0}}})
        session = SessionWithOmittedChild()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def save(directory, filename, response):
                target = directory / filename
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(response.content)
            result = capture_catalog(session, "store", base, root, {}, save)
            self.assertTrue(result["catalog_complete"])
            self.assertEqual(session.calls,
                             [(None, 0), ("child-a", 0), ("child-b", 0)])
            self.assertEqual(result["catalog_section_reports"][0]["subsections"], 2)
            raw = [json.loads((root / x["path"]).read_bytes())
                   for x in result["catalog_responses"]]
            self.assertEqual(_item_ids(merge_catalog_pages(base, raw)), {"a", "b"})



    def test_shared_child_is_requested_and_published_once(self):
        base = {"aisles": {"s": [{"catalogSectionUUID": "parent-a"},
                                 {"catalogSectionUUID": "parent-b"}]},
                "sections": [{"uuid": "parent-a", "subsectionUuids": ["shared"]},
                             {"uuid": "parent-b", "subsectionUuids": ["shared"]}]}
        class SharedChildSession:
            def __init__(self):
                self.calls = []
            def post(self, url, json, headers, timeout):
                filt = json["storeFilters"]
                part = (filt["subsectionUuids"] or filt["sectionUuids"])[0]
                self.calls.append(part)
                return Response({"status": "success", "data": {
                    "catalog": [{"payload": {"standardItemsPayload": {
                        "catalogItems": [sample_item("sku", "Product", 1000)]}}}],
                    "pagingInfo": {"hasMore": part != "shared",
                                   "offset": 1020 if part != "shared" else 0}}})
        session = SharedChildSession()
        with tempfile.TemporaryDirectory() as tmp:
            result = capture_catalog(session, "store", base, Path(tmp), {},
                                     lambda a,b,c: None)
        self.assertEqual(session.calls, ["parent-a", "shared", "parent-b"])
        self.assertEqual(result["catalog_reused_partitions"], 1)
        self.assertEqual(result["catalog_unique_skus"], 1)
        self.assertEqual(len(result["catalog_responses"]), 1)
        self.assertFalse(result["catalog_independent_inventory_verified"])

    def test_failed_alternative_cannot_confirm_empty_category(self):
        from unittest.mock import patch
        class EmptyAlternativeFailure:
            def __init__(self):
                self.calls = []
            def post(self, url, json, headers, timeout):
                alt = "sectionTypes" in json["storeFilters"]
                self.calls.append(alt)
                if alt:
                    return Response({"status": "failure", "data": {
                        "catalog": [], "pagingInfo": {"hasMore": False}}})
                return Response({"status": "success", "data": {
                    "catalog": [], "pagingInfo": {"hasMore": False}}})
        session = EmptyAlternativeFailure()
        with tempfile.TemporaryDirectory() as tmp, patch("catalog_complete.time.sleep"), \
                patch("catalog_complete.global_limiter.wait"):
            with self.assertRaisesRegex(RuntimeError, "native failure"):
                capture_catalog(session, "store",
                    {"aisles": {"s": [{"catalogSectionUUID": "parent"}]}},
                    Path(tmp), {}, lambda a,b,c: None)
        self.assertEqual(session.calls, [False, True] * 3)

    def test_partial_category_enumeration_is_not_complete(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, "category enumeration unverified"):
                capture_catalog(Session(), "store", {
                    "aisles": {"s": [{"catalogSectionUUID": "known"}]},
                    "catalogSectionPagingInfo": {"hasMore": True}},
                    Path(tmp), {}, lambda a,b,c: None)

    def test_empty_intermediate_page_does_not_change_query_mode(self):
        class EmptyFirst:
            def __init__(self):
                self.calls = []
            def post(self, url, json, headers, timeout):
                off = json["pagingInfo"]["offset"]
                self.calls.append((off, "sectionTypes" in json["storeFilters"]))
                items = [] if off == 0 else [sample_item("sku", "Product", 1000)]
                return Response({"data": {"catalog": [{"payload": {
                    "standardItemsPayload": {"catalogItems": items}}}],
                    "pagingInfo": {"hasMore": off == 0, "offset": 60}}})
        session = EmptyFirst()
        with tempfile.TemporaryDirectory() as tmp:
            result = capture_catalog(session, "store",
                {"aisles": {"s": [{"catalogSectionUUID": "parent"}]}},
                Path(tmp), {}, lambda a,b,c: None)
        self.assertEqual(session.calls, [(0, False), (60, False)])
        self.assertEqual(result["catalog_unique_skus"], 1)

    def test_leaf_boundary_1000_inclusive_recovers_without_subsections(self):
        """Real Watsons leaf: offset 960 -> next 1020, while offset 1000 is terminal."""
        base = {"aisles": {"s": [{"catalogSectionUUID": "leaf"}]}}
        class Leaf1000Session:
            def __init__(self):
                self.offsets = []
            def post(self, url, json, headers, timeout):
                off = json["pagingInfo"]["offset"]
                self.offsets.append(off)
                if off > 1000:
                    raise AssertionError("Must never request offset > 1000")
                if off == 0:
                    return Response({"status": "success", "data": {
                        "catalog": [{"payload": {"standardItemsPayload": {
                            "catalogItems": [sample_item("sku-0", "Item 0", 10000)]}}}],
                        "pagingInfo": {"hasMore": True, "offset": 960}}})
                if off == 960:
                    return Response({"status": "success", "data": {
                        "catalog": [{"payload": {"standardItemsPayload": {
                            "catalogItems": [sample_item("sku-960", "Item 960", 10000)]}}}],
                        "pagingInfo": {"hasMore": True, "offset": 1020}}})
                if off == 1000:
                    return Response({"status": "success", "data": {
                        "catalog": [{"payload": {"standardItemsPayload": {
                            "catalogItems": [sample_item("sku-1000", "Item 1000", 10000)]}}}],
                        "pagingInfo": {"hasMore": False}}})
                raise AssertionError(f"Unexpected offset {off}")
        session = Leaf1000Session()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def save(directory, name, response):
                p = directory / name
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(response.content)
            result = capture_catalog(session, "store", base, root, {}, save)
            self.assertTrue(result["catalog_complete"])
            self.assertEqual(session.offsets, [0, 960, 1000])
            self.assertEqual(result["catalog_unique_skus"], 3)
            self.assertEqual(result["catalog_section_reports"][0]["mode"], "section_boundary_1000")

    def test_leaf_boundary_1000_still_truncated_fails_closed(self):
        base = {"aisles": {"s": [{"catalogSectionUUID": "leaf"}]}}
        class TruncatedAt1000Session:
            def __init__(self):
                self.offsets = []
            def post(self, url, json, headers, timeout):
                off = json["pagingInfo"]["offset"]
                self.offsets.append(off)
                if off > 1000:
                    raise AssertionError("Must never request offset > 1000")
                return Response({"status": "success", "data": {
                    "catalog": [{"payload": {"standardItemsPayload": {
                        "catalogItems": [sample_item(f"sku-{off}", "Item", 10000)]}}}],
                    "pagingInfo": {"hasMore": True, "offset": 1020 if off < 1000 else 1060}}})
        session = TruncatedAt1000Session()
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, "native subsection UUIDs unavailable"):
                capture_catalog(session, "store", base, Path(tmp), {}, lambda a, b, c: None)
        self.assertEqual(session.offsets, [0, 1000])



class BoundaryFirstRouting(unittest.TestCase):
    @staticmethod
    def page(items, more=False, nxt=None):
        return Response({"status": "success", "data": {
            "catalog": [{"payload": {"standardItemsPayload": {
                "catalogItems": [{"uuid": x} for x in items]}}}] if items else None,
            "pagingInfo": {"hasMore": more, "offset": nxt}}})

    def capture(self, base, replies, parallel=False):
        from unittest.mock import patch
        from concurrent.futures import ThreadPoolExecutor
        from live_pool_worker import IdleHelpers
        calls = []
        class ProbeSession:
            def __enter__(self):return self
            def __exit__(self,*args):return False
            def post(self, url, json, headers, timeout):
                filters = json["storeFilters"]
                section = (filters["sectionUuids"] or [None])[0]
                child = (filters["subsectionUuids"] or [None])[0]
                key = (section, child, json["pagingInfo"]["offset"])
                calls.append(key)
                if key not in replies:
                    raise AssertionError(f"Unexpected request {key}")
                return replies[key]
        with tempfile.TemporaryDirectory() as tmp, \
                patch("catalog_complete.global_limiter.wait"), \
                patch("catalog_complete.global_limiter.record_success"):
            root = Path(tmp)
            def save(directory, name, response):
                p = directory / name
                p.parent.mkdir(parents=True, exist_ok=True)
                if p.exists():
                    raise AssertionError(f"Duplicate raw path {name}")
                p.write_bytes(response.content)
            if parallel:
                with ThreadPoolExecutor(max_workers=2) as workers:
                    helpers=IdleHelpers(workers)
                    helpers.configure(2)
                    result=capture_catalog(ProbeSession(),"store",base,root,{},save,
                        probe_first=True,session_factory=ProbeSession,helper_submit=helpers.try_submit)
                    self.assertGreater(helpers.submitted,0)
            else:
                result = capture_catalog(ProbeSession(), "store", base, root, {}, save,
                                         probe_first=True)
        return result, calls

    def test_whole_store_even_without_aisles(self):
        result, calls = self.capture({"aisles": {}}, {
            (None, None, 1000): self.page([]),
            (None, None, 0): self.page(["a", "b"]),
        })
        self.assertEqual(calls, [(None,None,1000), (None,None,0)])
        self.assertEqual(result["catalog_unique_skus"], 2)
        self.assertTrue(result["catalog_complete"])

    def test_whole_store_empty_boundary_with_false_positive_has_more(self):
        result, calls = self.capture({"aisles": {}}, {
            (None, None, 1000): self.page([], True, 1060),
            (None, None, 0): self.page(["a"], True, 960),
            (None, None, 960): self.page([], True, 1020),
        })
        self.assertEqual(calls, [(None,None,1000),(None,None,0),(None,None,960)])
        self.assertTrue(result["catalog_responses"][-1]["boundary_empty"])
        self.assertTrue(result["catalog_section_reports"][0]["terminal_has_more"])
        self.assertFalse(result["catalog_independent_inventory_verified"])

    def test_large_store_only_probes_whole_and_discovers_missing_children(self):
        base = {"aisles": {"store": [{"catalogSectionUUID": "big"},
                                    {"catalogSectionUUID": "small"}]},
                "sections": [{"uuid":"big","subsectionUuids":["a"]}]}
        prefix = self.page(["sku-a", "sku-b"],True,1020)
        prefix.obj["data"]["catalog"][0]["payload"]["standardItemsPayload"]["catalogItems"][1]["subsectionUuid"]="b"
        prefix.content=json.dumps(prefix.obj).encode()
        result, calls = self.capture(base, {
            (None,None,1000): self.page(["sku-b"],True,1060),
            ("big",None,0): prefix,
            (None,"a",0): self.page(["sku-a"]),
            (None,"b",0): self.page(["sku-b"]),
            ("small",None,0): self.page(["sku-c"]),
        })
        self.assertEqual(calls, [(None,None,1000),("big",None,0),
                                (None,"a",0),(None,"b",0),("small",None,0)])
        self.assertEqual(result["catalog_unique_skus"], 3)
        self.assertTrue(result["catalog_complete"])
        self.assertEqual(result["catalog_section_reports"][0]["subsections"],2)

    def test_same_first_page_cannot_classify_short_or_deep_parent(self):
        # Both native responses have hasMore=true, offset=60 and the same
        # visible children. Only the later actual pagination distinguishes them.
        base={"aisles":{"store":[{"catalogSectionUUID":"p"}]},
              "sections":[{"uuid":"p","subsectionUuids":["a","b"]}]}
        first=self.page(["sku-a"],True,60)
        first.obj["data"]["catalog"][0]["payload"]["standardItemsPayload"]["catalogItems"][0]["subsectionUuid"]="a"
        first.content=json.dumps(first.obj).encode()
        short=self.page(["sku-b"])
        result,calls=self.capture(base,{
            (None,None,1000):self.page(["sku-b"],True,1060),
            ("p",None,0):first,("p",None,60):short,
        })
        self.assertEqual(calls,[(None,None,1000),("p",None,0),("p",None,60)])
        self.assertEqual(result["catalog_unique_skus"],2)
        self.assertEqual(result["catalog_section_reports"][0]["subsections"],0)
        deep=self.page(["sku-b"],True,1020)
        deep.obj["data"]["catalog"][0]["payload"]["standardItemsPayload"]["catalogItems"][0]["subsectionUuid"]="b"
        deep.content=json.dumps(deep.obj).encode()
        result,calls=self.capture(base,{
            (None,None,1000):self.page(["sku-b"],True,1060),
            ("p",None,0):first,("p",None,60):deep,
            (None,"a",0):self.page(["sku-a"]),(None,"b",0):self.page(["sku-b"]),
        })
        self.assertEqual(calls,[(None,None,1000),("p",None,0),("p",None,60),
                                (None,"a",0),(None,"b",0)])
        self.assertEqual(result["catalog_unique_skus"],2)
        self.assertEqual(result["catalog_section_reports"][0]["subsections"],2)

    def test_promotion_parent_with_many_children_keeps_terminal_pages(self):
        # Actual Watsons promotion scope: five pages, 241 unique items;
        # splitting its declared 60 children unnecessarily queries other items.
        base={"aisles":{"store":[{"catalogSectionUUID":"promo"}]},
              "sections":[{"uuid":"promo","subsectionUuids":[f"child-{i}" for i in range(60)]}]}
        replies={(None,None,1000):self.page(["sku-4"],True,1060)}
        for i in range(5):
            p=self.page([f"sku-{i}"],i<4,(i+1)*60 if i<4 else None)
            p.obj["data"]["catalog"][0]["payload"]["standardItemsPayload"]["catalogItems"][0]["subsectionUuid"]=f"child-{i}"
            p.content=json.dumps(p.obj).encode()
            replies[("promo",None,i*60)]=p
        result,calls=self.capture(base,replies)
        self.assertEqual(calls,[(None,None,1000)]+[("promo",None,i*60) for i in range(5)])
        self.assertEqual(result["catalog_unique_skus"],5)
        self.assertEqual(result["catalog_section_reports"][0]["subsections"],0)

    def test_shared_child_native_request_is_reused(self):
        base = {"aisles":{"store":[{"catalogSectionUUID":"p"},{"catalogSectionUUID":"q"}]},
                "sections":[{"uuid":"p","subsectionUuids":["a"]},{"uuid":"q","subsectionUuids":["a"]}]}
        result,calls=self.capture(base,{
            (None,None,1000):self.page(["sku"],True,1060),
            ("p",None,0):self.page(["sku"],True,1020),
            ("q",None,0):self.page(["sku"],True,1020),
            (None,"a",0):self.page(["sku"]),
        })
        self.assertEqual(calls.count((None,"a",0)),1)
        self.assertEqual(result["catalog_unique_skus"],1)
        self.assertEqual(len(result["catalog_responses"]),1)
        self.assertTrue(result["catalog_complete"])

    def test_parallel_parent_discovery_reuses_shared_child(self):
        base={"aisles":{"store":[{"catalogSectionUUID":"p"},{"catalogSectionUUID":"q"}]},
              "sections":[{"uuid":"p","subsectionUuids":["a"]},{"uuid":"q","subsectionUuids":["a"]}]}
        result,calls=self.capture(base,{
            (None,None,1000):self.page(["sku"],True,1060),
            ("p",None,0):self.page(["sku"],True,1020),
            ("q",None,0):self.page(["sku"],True,1020),
            (None,"a",0):self.page(["sku"]),
        },parallel=True)
        self.assertCountEqual(calls,[(None,None,1000),("p",None,0),("q",None,0),(None,"a",0)])
        self.assertEqual(len(result["catalog_responses"]),1)
        self.assertEqual(result["catalog_unique_skus"],1)

    def test_access_denial_is_not_an_empty_page(self):
        failure = Response({"status":"failure","data":{"code":403}})
        with self.assertRaisesRegex(RuntimeError, "access rejected"):
            self.capture({"aisles":{}}, {(None,None,1000): failure})

    def test_boundary_item_recovers_explicit_missing_native_child(self):
        base = {"aisles":{"store":[{"catalogSectionUUID":"p"}]},
                "sections":[{"uuid":"p","subsectionUuids":["a"]}]}
        boundary=self.page(["missing"],True,1060)
        boundary.obj["data"]["catalog"][0]["payload"]["standardItemsPayload"]["catalogItems"][0]["subsectionUuid"]="b"
        boundary.content=json.dumps(boundary.obj).encode()
        result,calls=self.capture(base,{
            (None,None,1000):boundary,
            ("p",None,0):self.page(["different"]),
            (None,"b",0):self.page(["missing","other"]),
        })
        self.assertEqual(calls,[(None,None,1000),("p",None,0),(None,"b",0)])
        self.assertEqual(result["catalog_unique_skus"],3)
        self.assertTrue(result["catalog_complete"])
        self.assertFalse(result["catalog_independent_inventory_verified"])

    def test_boundary_child_that_still_omits_sku_is_not_complete(self):
        base={"aisles":{"store":[{"catalogSectionUUID":"p"}]}}
        boundary=self.page(["missing"],True,1060)
        boundary.obj["data"]["catalog"][0]["payload"]["standardItemsPayload"]["catalogItems"][0]["subsectionUuid"]="b"
        boundary.content=json.dumps(boundary.obj).encode()
        result,calls=self.capture(base,{
            (None,None,1000):boundary,
            ("p",None,0):self.page(["different"]),
            (None,"b",0):self.page(["other"]),
        })
        self.assertFalse(result["catalog_complete"])
        self.assertTrue(result["catalog_partial"])
        self.assertEqual(result["catalog_unique_skus"],3)

    def test_nonempty_boundary_not_in_child_results_fails(self):
        base = {"aisles":{"store":[{"catalogSectionUUID":"p"}]},
                "sections":[{"uuid":"p","subsectionUuids":["a"]}]}
        result,calls=self.capture(base, {
            (None,None,1000):self.page(["missing"],True,1060),
            ("p",None,0):self.page(["different"],True,1020),
            (None,"a",0):self.page(["different"]),
        })
        self.assertFalse(result["catalog_complete"])
        self.assertTrue(result["catalog_partial"])
        self.assertEqual(result["catalog_unique_skus"],2)


def _item_ids(native):
    ids=set()
    for group in native.get("catalogSectionsMap",{}).values():
        for section in group:
            for item in (((section.get("payload") or {})
                          .get("standardItemsPayload") or {}).get("catalogItems") or []):
                ids.add(item["uuid"])
    return ids



class FifoRateLimiterTests(unittest.TestCase):
    def test_production_baseline(self):
        from menu_core import global_limiter
        self.assertEqual(global_limiter.min_interval, 0.18)
        self.assertEqual(global_limiter.max_interval, 0.30)

    def test_fifo_admission_and_spacing(self):
        import time
        import threading
        from menu_core import AdaptiveRateLimiter
        limiter = AdaptiveRateLimiter(0.01, 0.01)
        from collections import deque
        released = []
        class TracedQueue(deque):
            def popleft(self):
                ticket = super().popleft()
                released.append((ticket, time.monotonic()))
                return ticket
        limiter.pending = TracedQueue()
        with limiter.condition:
            limiter.pause_until = time.monotonic() + 10
        threads = []
        try:
            for _ in range(8):
                t = threading.Thread(target=limiter.wait, daemon=True)
                threads.append(t)
                t.start()
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    with limiter.lock:
                        if len(limiter.pending) == len(threads):
                            break
                    time.sleep(0.001)
                else:
                    self.fail("FIFO caller failed to enqueue")
            with limiter.condition:
                expected = list(limiter.pending)
                limiter.pause_until = time.monotonic()
                limiter.condition.notify_all()
            for t in threads:
                t.join(timeout=2)
                self.assertFalse(t.is_alive())
            snapshot = limiter.snapshot()
            self.assertEqual(snapshot["requests"], 8)
            self.assertEqual([ticket for ticket, _ in released], expected)
            self.assertTrue(all(b[1]-a[1] >= 0.009 for a,b in zip(released,released[1:])))
            self.assertEqual(snapshot["limiter_peak_waiters"], 8)
            self.assertGreaterEqual(snapshot["limiter_max_wait_seconds"], 0.06)
            self.assertFalse(limiter.pending)
        finally:
            with limiter.condition:
                limiter.pause_until = 0
                limiter.condition.notify_all()

    def test_retry_after_applies_to_all_waiters(self):
        import time
        from menu_core import AdaptiveRateLimiter
        limiter = AdaptiveRateLimiter(0.10, 0.10)
        limiter.wait()
        limiter.trigger_backoff(0, retry_after=0.2)
        snap = limiter.snapshot()
        self.assertEqual(snap["rate_limit_events"], 1)
        self.assertGreaterEqual(snap["cooldown_remaining_seconds"], 0.1)
        self.assertGreaterEqual(snap["interval_seconds"], 0.65)
        limiter.wait()
        self.assertGreaterEqual(limiter.snapshot()["limiter_max_wait_seconds"], 0.60)
        with limiter.lock:
            limiter.last_throttle_at = time.monotonic() - 61
        for _ in range(400):
            limiter.record_success()
        self.assertEqual(limiter.snapshot()["interval_seconds"], 0.10)


if __name__ == "__main__":
    unittest.main()
