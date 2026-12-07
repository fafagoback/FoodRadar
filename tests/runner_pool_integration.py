"""Integration fixture: real coordinator/client adapters with synthetic stores only."""
import argparse,hashlib,json,os,sys,tempfile,time,uuid
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from crawl_queue import initial_state
from sb_task_pool import SupabaseQueue
from db_task_pool import DBTaskPool
from runner_pool.runtime import artifact
from pool_identity import identity

N=1000
IDS=[str(uuid.UUID(int=i+1)) for i in range(N)]
def client(phase):
    run,attempt=identity()
    if phase=="crawl":return SupabaseQueue(ROOT,run,attempt)
    return DBTaskPool(plan={"pool_run_id":run,"pool_attempt":attempt})
def seed(phase):
    p=client(phase);run,attempt=identity()
    if phase=="crawl":
        p.initialize(initial_state(run,"synthetic","synthetic",IDS))
    else:
        result=p.command("seed",rows=[{"store_uuid":s,"source":{"source_run_id":run},"priority":1} for s in IDS])
        assert result["inserted"]==N
        assert p.status()=={"pending":N}
def worker(phase,w):
    p=client(phase);owner=f"accept-{w}";count=0;seq=0;records=[]
    if phase=="crawl":p.verify_roster("synthetic","synthetic",IDS)
    def pulse():return p.pulse(w-1,owner) if phase=="crawl" else p.pulse(w)
    def claim():
        if phase=="crawl":
            jobs,_=p.exchange(owner,w-1,1,{}, {})
            return (jobs[0][1],jobs[0][3]["token"]) if jobs else None
        row=p.claim(w).get("claimed")
        return (row["store_uuid"],row["lease_token"]) if row else None
    def flush():
        nonlocal count,seq
        if not records:return
        seq+=1
        name=f"synthetic-{phase}-{w}-{seq}"
        with tempfile.TemporaryDirectory() as d:
            Path(d,"records.json").write_text(json.dumps(records))
            receipt=artifact("upload",name,d)
            assert receipt and receipt.get("id")
        if phase=="crawl":
            p.finalize_batch(owner,{sid:tok for sid,tok in records},{},receipt["id"],name)
        else:
            p.finalize_batch(w,name,[{"store_uuid":sid,"token":tok,"sha256":hashlib.sha256(sid.encode()).hexdigest()} for sid,tok in records])
        count+=len(records);records.clear()
    last=time.monotonic()
    while True:
        row=claim()
        if row:
            records.append(row)
            time.sleep(.003)
            if len(records)>=100:flush()
        else:flush()
        if not row or time.monotonic()-last>=3:
            s=pulse();last=time.monotonic()
            if s.get("completed",0)==N:
                assert not records;break
            if s.get("failed"):raise RuntimeError(s)
            if not row:time.sleep(.1)
    print("FRT_RUNNER_POOL_INTEGRATION_PASS "+json.dumps({"phase":phase,"worker":w,"completed":count}),flush=True)
def verify(phase):
    p=client(phase)
    if phase=="crawl":
        s=p.read()
        assert len(s["completed"])==N and not s["pending"] and not s["leased"]
    else:
        assert p.status()=={"completed":N}
        rows=list(p.results())
        assert {r["store_uuid"] for r in rows}==set(IDS) and len(rows)==N
        assert sum(g["count"] for g in p.artifact_digests()["groups"])==N
    print("FRT_RUNNER_POOL_SNAPSHOT_PASS "+phase,flush=True)

if __name__=="__main__":
    a=argparse.ArgumentParser()
    a.add_argument("mode",choices=["seed","worker","verify"])
    a.add_argument("phase",choices=["crawl","db"])
    a.add_argument("--worker",type=int,default=1)
    args=a.parse_args()
    if args.mode=="worker":worker(args.phase,args.worker)
    elif args.mode=="seed":seed(args.phase)
    else:verify(args.phase)
