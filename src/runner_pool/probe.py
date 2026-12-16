"""Real GitHub Runner load test; the store payloads and results are synthetic."""
import argparse,concurrent.futures,hashlib,json,os,sys,time,uuid,threading,random
from pathlib import Path
from .network import Peer,atomic
from .storage import Pool

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--peer",type=int,required=True)
    p.add_argument("--workers",type=int,default=15)
    p.add_argument("--tasks",type=int,default=100000)
    p.add_argument("--dir",type=Path,default=Path("/tmp/fr-runner-pool"))
    a=p.parse_args();d=a.dir;d.mkdir(parents=True,exist_ok=True)
    scope=f'{os.environ["GITHUB_RUN_ID"]}:{os.environ["GITHUB_RUN_ATTEMPT"]}:stress'
    if a.peer==0:
        pool=Pool(d/"pool.sqlite",os.environ["GITHUB_RUN_ID"],int(os.environ["GITHUB_RUN_ATTEMPT"]),"crawl",lease=120)
        for start in range(0,a.tasks,1000):
            pool.dispatch(0,uuid.uuid4().hex,"seed",{"epoch":"stress","source_sha":os.environ["GITHUB_SHA"],"rows":[{"sid":f"store-{i:06d}","weight":400} for i in range(start,min(start+1000,a.tasks))]})
        ready=set()
        def dispatch(peer,rid,op,args):
            if op=="hello":
                ready.add(peer)
                return {"ready":len(ready)}
            return pool.dispatch(peer,rid,op,args)
        node=Peer(0,scope,d,dispatch,drop=.005)
        start=time.monotonic()
        while len(node.keys)<a.workers:
            if time.monotonic()-start>600:raise TimeoutError(f"only {len(node.keys)} peers registered")
            time.sleep(.2)
        print(f"POOL_READY {len(node.keys)} peers",flush=True)
        while True:
            status=pool.status()
            if status.get("completed",0)+status.get("failed",0)==a.tasks:
                if status!={"completed":a.tasks}:raise RuntimeError(status)
                break
            if time.monotonic()-start>900:raise TimeoutError(status)
            time.sleep(1)
        # Keep the server alive for each client's final status query and verification.
        # Keep serving final status while peers drain; a relay-only peer may
        # still be completing its last RPC when the global roster is finished.
        time.sleep(30)
        counts=dict(pool.db.execute("SELECT worker,count(*) FROM tasks WHERE status='completed' GROUP BY worker"))
        tries=pool.db.execute("SELECT sum(tries) FROM tasks").fetchone()[0]
        print("POOL_DISTRIBUTION "+json.dumps(counts),flush=True)
        assert len(counts)==a.workers and sum(counts.values())==a.tasks and tries==a.tasks
        out={"tasks":a.tasks,"workers":a.workers,"completed":sum(counts.values()),"claims":tries,"distribution":counts,"relay_received":node.relay_received,"relay_sent":node.relay_sent,"seconds":round(time.monotonic()-start-30,2)}
        print("RUNNER_POOL_STRESS_PASS "+json.dumps(out),flush=True)
        pool.backup(d/"final.sqlite");atomic(d/"report.json",out);node.close()
    else:
        node=Peer(a.peer,scope,d,drop=.005)
        start=time.monotonic()
        # A common gate ensures every runner starts the same stress test.
        while not (d/"start").exists():
            if time.monotonic()-start>600:raise TimeoutError("start gate")
            time.sleep(.1)
        while True:
            if node.call("hello",{})["ready"]==a.workers:break
            if time.monotonic()-start>600:raise TimeoutError("authenticated start barrier")
            time.sleep(.5)
        owner=f"probe-{a.peer}"
        completed=0
        def process(row):
            # Each slot owns exactly one task; intentionally vary speeds.
            time.sleep(.0005*(1+a.peer%4))
            return row
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
            while True:
                rid=uuid.uuid4().bytes
                req={"worker":a.peer,"owner":owner,"slots":8,"finished":[]}
                data=node.call("exchange",req,rid=rid)
                if completed==0:
                    assert node.call("exchange",req,rid=rid)==data,"replayed claim allocated different tasks"
                if not data["claimed"]:
                    if data["drained"]:break
                    time.sleep(.15);continue
                rows=list(executor.map(process,data["claimed"]))
                args={"owner":owner,"artifact_id":a.peer,"batch_name":f"synthetic-{a.peer}","finished":[{"task_key":r["task_key"],"token":r["lease_token"]} for r in rows]}
                ans=node.call("finalize",args)
                assert ans["completed"]==len(rows)
                completed+=len(rows)
        status=node.call("control",{"action":"status"})
        assert status.get("completed",0)==a.tasks
        out={"peer":a.peer,"completed":completed,"calls":node.calls,"resends":node.retries,"relay_received":node.relay_received,"relay_sent":node.relay_sent,"relay_forwarded":node.relay_forwarded,"seconds":round(time.monotonic()-start,2)}
        atomic(d/"report.json",out);print("RUNNER_WORKER_PASS "+json.dumps(out),flush=True);node.close()

if __name__=="__main__":main()
