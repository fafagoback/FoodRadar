"""Bounded read-only live comparison of grouped and single category capture.
No task pools, database, Raw publishing or deployment. Stop on denied/rate-limited API.
"""
import json,os,sys,tempfile
from pathlib import Path
from collections import Counter
import requests
from huggingface_hub import hf_hub_download
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from raw_capture import fetch_store_raw
from catalog_complete import _catalog_entries

class ProbeSession(requests.Session):
    requests_made=0
    halted=False
    def post(self,*args,**kwargs):
        if ProbeSession.halted or ProbeSession.requests_made>=60:
            raise RuntimeError("Probe request budget or upstream refusal")
        ProbeSession.requests_made+=1
        response=super().post(*args,**kwargs)
        code=""
        if response.status_code==200:
            try:
                obj=response.json()
                if obj.get("status")=="failure":code=str((obj.get("data") or {}).get("code"))
            except (ValueError,AttributeError):pass
        if response.status_code in (401,403,429) or code in ("401","403","429"):
            ProbeSession.halted=True
            raise RuntimeError("Upstream refused or rate-limited probe; stopped")
        return response

def inventory(root,result):
    items=Counter()
    for row in result.get("catalog_responses",[]):
        body=json.loads((root/row["path"]).read_bytes())
        _,groups=_catalog_entries(body)
        for group in groups:
            section=(group.get("catalogSectionUUID") or group.get("sectionUuid")) if row.get("section_uuids") else row["section_uuid"]
            for item in ((group.get("payload") or {}).get("standardItemsPayload") or {}).get("catalogItems") or []:
                items[(section,json.dumps(item,sort_keys=True,ensure_ascii=False,separators=(",",":")))]+=1
    return items

def main():
    config=json.loads((ROOT/"config.json").read_text())
    manifest=json.loads(Path(hf_hub_download(config["hf_repo_id"],"Raw/latest.json",repo_type="dataset",token=os.environ.get("HF_TOKEN"))).read_text())
    candidates=[]
    for store in manifest.get("stores",[]):
        reports=store.get("catalog_section_reports") or []
        if store.get("success") and not store.get("inactive") and 2<=len(reports)<=4 and all(r.get("pages")==1 and not r.get("subsections") for r in reports):
            candidates.append(store)
    candidates.sort(key=lambda s:(len(s.get("catalog_section_reports",[])),s["store_uuid"]))
    matched=0;attempted=0
    os.environ["FOODRADAR_CATALOG_429_RETRIES"]="1"
    for store in candidates[:5]:
        if ProbeSession.halted or ProbeSession.requests_made>=45:break
        attempted+=1
        item={"store_uuid":store["store_uuid"],"store_url":store["store_url"],"discovered_points":[{"lat":config["latitude"],"lon":config["longitude"],"county":"台北市"}]}
        with tempfile.TemporaryDirectory() as tmp:
            first=Path(tmp)/"single";second=Path(tmp)/"grouped"
            baseline=fetch_store_raw(item,first,max_retries=1,session_factory=ProbeSession,catalog_options={"grouped_catalog":False})
            if ProbeSession.halted:break
            candidate=fetch_store_raw(item,second,max_retries=1,session_factory=ProbeSession,catalog_options={"grouped_catalog":True})
            grouped=any(r.get("section_uuids") for r in candidate.get("catalog_responses",[]))
            if not grouped:
                for path in second.rglob("*group-*.body"):
                    try:
                        body=json.loads(path.read_bytes()); data,entries=_catalog_entries(body)
                        groups=[]
                        for entry in entries[:8]:
                            standard=(entry.get("payload") or {}).get("standardItemsPayload") or {}
                            items=standard.get("catalogItems") or []
                            sample=items[0] if items else {}
                            groups.append({"group_keys":sorted(entry),"standard_keys":sorted(standard),"group_section":{k:v for k,v in entry.items() if "uuid" in k.lower() and isinstance(v,str)},"sample_item_section":{k:v for k,v in sample.items() if ("section" in k.lower()) and isinstance(v,str)},"count":len(items)})
                        print("GROUP_RESPONSE_SHAPE="+json.dumps({"paging":data["pagingInfo"],"groups":groups}),flush=True)
                    except Exception as exc:print("GROUP_RESPONSE_SHAPE_ERROR="+str(exc),flush=True)
            same=bool(baseline.get("success") and candidate.get("success") and not baseline.get("inactive") and not candidate.get("inactive") and inventory(first,baseline)==inventory(second,candidate) and baseline.get("catalog_section_count")==candidate.get("catalog_section_count"))
            row={"store":item["store_uuid"],"grouped":grouped,"same_native_items":same,"single_pages":len(baseline.get("catalog_responses",[])),"grouped_pages":len(candidate.get("catalog_responses",[])),"error":candidate.get("error") or baseline.get("error")}
            print("CATALOG_GROUPING_PROBE="+json.dumps(row),flush=True)
            if grouped and not same:
                raise SystemExit("Grouped response differs; keep disabled")
            if grouped and same and row["grouped_pages"]<row["single_pages"]:matched+=1
            if matched>=3:break
    print("CATALOG_GROUPING_RESULT="+json.dumps({"attempted":attempted,"matched":matched,"requests":ProbeSession.requests_made,"halted":ProbeSession.halted}),flush=True)
    if matched<3 or ProbeSession.halted:raise SystemExit("Insufficient live equivalence; keep disabled")

if __name__=="__main__":main()
