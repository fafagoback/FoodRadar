"""Evaluate exact same-batch delivery observations; no live UE requests."""
import argparse
import json
import math
import sqlite3
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import zstandard as zstd
from compact_web_v2_codecs import _unpack,leb128_decode
from fr_db.delivery_projection import distance_km


def evaluate(path):
    with sqlite3.connect(path) as db:
        dec=zstd.ZstdDecompressor()
        def read(key):
            return _unpack(dec.decompress(db.execute("SELECT payload FROM relational_frontend_index WHERE key=?",(key,)).fetchone()[0]))
        master={r[0]:r[1:] for r in db.execute("SELECT id,lower(hex(uuid)),name,lat,lon,active FROM relational_stores")}
        delivery=read("delivery_points")
        pts=delivery["points"]
        members={}
        for key in sorted({p[3] for p in pts}):
            for pid,n,deltas in read(key):
                ids=set()
                last=0
                for d in leb128_decode(deltas,n):
                    last+=d
                    if master[last][4]:
                        ids.add(last)
                members[pid]=ids
        thresholds=(1.5,2,2.5,3,5)
        counts={r:{"tp":0,"fp":0,"fn":0,"points":0,"predicted":0} for r in thresholds}
        examples=[]
        def far(ids,lat,lon):
            return {sid for sid in ids if master[sid][2] is None or master[sid][3] is None
                or distance_km(lat,lon,master[sid][2],master[sid][3])>5}
        for pid,lat,lon,_ in pts:
            actual=far(members[pid],lat,lon)
            neighbors=[(distance_km(lat,lon,q[1],q[2]),q[0]) for q in pts if q[0]!=pid]
            for r in thresholds:
                predicted=set()
                for d,other in neighbors:
                    if d<=r:predicted.update(members[other])
                predicted=far(predicted,lat,lon)
                c=counts[r];c["points"]+=1;c["tp"]+=len(predicted&actual)
                c["fp"]+=len(predicted-actual);c["fn"]+=len(actual-predicted);c["predicted"]+=len(predicted)
            for sid in actual:
                uuid,name,a,b,_=master[sid]
                if a is None or b is None:continue
                is_costco="costco" in (name or "").lower() or "好市多" in (name or "")
                if is_costco or len(examples)<10:
                    examples.append({"point_id":pid,"point_lat":lat,"point_lon":lon,
                        "store_uuid":uuid,"store_name":name,"distance_km":distance_km(lat,lon,a,b),"costco":is_costco})
        for r,c in counts.items():
            c["recall_proxy"]=c["tp"]/max(1,c["tp"]+c["fn"])
            c["precision_proxy"]=c["tp"]/max(1,c["tp"]+c["fp"])
            c["mean_remote_candidates"]=c["predicted"]/max(1,c["points"])
        examples.sort(key=lambda x:(not x["costco"],-x["distance_km"]))
        return {"source":delivery["source"],"points":len(pts),"holdout":counts,
                "examples":examples[:30],"note":"Feed observation holdout proxy, not confirmed address-level deliverability. Existing search radius not changed."}

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--db",type=Path,required=True)
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    result=evaluate(a.db)
    a.report.write_text(json.dumps(result,ensure_ascii=False,indent=2))
    print("FRT_DELIVERY_HOLDOUT="+json.dumps(result,ensure_ascii=False),flush=True)
