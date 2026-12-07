"""One coordinator Runner per live stage; upload only signaling and periodic snapshots."""
import argparse,concurrent.futures,json,os,sqlite3,subprocess,tempfile,threading,time,uuid
from pathlib import Path
from .network import Peer
from .runtime import artifact,context,publish_signal,recover_signal
from .storage import Pool

def file_identity(path):
    with sqlite3.connect(f"file:{Path(path).resolve()}?mode=ro",uri=True) as db:
        row=db.execute("SELECT value FROM meta WHERE key='identity'").fetchone()
    if not row:raise ValueError("Missing pool identity")
    run,attempt,phase=json.loads(row[0])
    return str(run),int(attempt),phase

def save(pool,prefix,label):
    with tempfile.TemporaryDirectory() as tmp:
        p=Path(tmp)/"pool.sqlite"
        pool.backup(p,compact=True)
        # Verify the standalone snapshot, not an uncheckpointed WAL.
        with sqlite3.connect(p) as db:
            if db.execute("PRAGMA quick_check").fetchone()[0]!="ok":
                raise RuntimeError("Pool snapshot failed SQLite check")
        for retry in range(4):
            try:
                result=artifact("upload",f"{prefix}-{label}",tmp)
                if not result or not result.get("id"):raise RuntimeError("Pool snapshot upload not durable")
                break
            except (OSError,RuntimeError,subprocess.TimeoutExpired):
                if retry==3:raise
                time.sleep(2**retry)
        print("RUNNER_POOL_SNAPSHOT="+json.dumps({"name":f"{prefix}-{label}","artifact_id":result["id"],"status":pool.status(),"bytes":p.stat().st_size}),flush=True)

def terminal_jobs(prefix,expected_workers):
    if not prefix or not os.environ.get("GH_TOKEN"):return False
    path=f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{os.environ['GITHUB_RUN_ID']}/jobs?filter=latest&per_page=100"
    p=subprocess.run(["gh","api",path,"--paginate","--jq",".jobs[] | [.name,.status] | @tsv"],
                     capture_output=True,text=True,timeout=30)
    if p.returncode:return False
    rows=[line.split("\t") for line in p.stdout.splitlines()]
    selected=[r for r in rows if len(r)==2 and r[0].startswith(prefix)]
    return len(selected)==expected_workers and all(r[1]=="completed" for r in selected)

def run(phase,path,workers,deadline_seconds):
    run_id,attempt,actual_phase=file_identity(path)
    if phase!=actual_phase:raise ValueError("Wrong pool phase")
    from pool_identity import identity
    if identity({"pool_run_id":run_id,"pool_attempt":attempt})!=(run_id,attempt):
        raise ValueError("Wrong pool run")
    prefix,scope=context(phase,run_id,attempt)
    pool=Pool(path,run_id,attempt,phase)
    total=sum(pool.status().values())
    if total<=0:raise RuntimeError("Empty pool")
    stop=threading.Event()
    start=time.monotonic();sequence=0
    # Reruns may start with a durable snapshot from a stopped coordinator.
    # Every old, unfinished lease is fenced off before the new coordinator starts.
    pool.dispatch(0,uuid.uuid4().hex,"requeue",{})
    node=Peer(0,scope,Path(tempfile.mkdtemp(prefix="fr-runner-coordinator-")),pool.dispatch)
    publish_signal(prefix,0,node.dir)
    def signals():
        missing=set(range(1,workers+1))
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            while missing and not stop.is_set():
                pending={ex.submit(recover_signal,prefix,i,node.dir):i for i in missing}
                for future in concurrent.futures.as_completed(pending):
                    i=pending[future]
                    try:
                        if future.result():missing.discard(i)
                    except Exception as exc:
                        print("RUNNER_POOL_SIGNAL_RETRY "+str(i)+" "+type(exc).__name__,flush=True)
                stop.wait(3)
        if not missing and not stop.is_set():
            # One immutable endpoint roster, so workers do not all download
            # 15 individual signaling Artifacts during normal startup.
            with tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp)
                (p/"0.json").write_bytes((node.dir/"endpoint.json").read_bytes())
                for i in range(1,workers+1):
                    (p/f"{i}.json").write_bytes((node.dir/"peers"/f"{i}.json").read_bytes())
                try:
                    artifact("upload",prefix+"-roster",tmp)
                    print("RUNNER_POOL_PEER_ROSTER_READY",flush=True)
                except Exception as exc:
                    print("RUNNER_POOL_PEER_ROSTER_RETRY_FALLBACK "+type(exc).__name__,flush=True)
    t=threading.Thread(target=signals,daemon=True);t.start()
    print("RUNNER_POOL_READY="+json.dumps({"phase":phase,"tasks":total,"workers":workers}),flush=True)
    last_checkpoint=start;last_state=None;last_jobs=start;final_saved=False
    try:
        while True:
            now=time.monotonic()
            status=pool.status()
            finished=status.get("completed",0)+status.get("failed",0)
            if sum(status.values())!=total:raise RuntimeError("Task roster changed")
            if finished==total and not final_saved:
                save(pool,prefix,"final")
                final_saved=True
            # Late workers may still be initializing; keep the pool available
            # until the entire matrix reaches a terminal state.
            if not final_saved and now-last_checkpoint>=300:
                stamp=(status.get("completed",0),status.get("failed",0))
                if stamp!=last_state:
                    sequence+=1;save(pool,prefix,f"checkpoint-{sequence:06d}")
                    last_state=stamp
                last_checkpoint=now
            if now-last_jobs>=(5 if final_saved else 30):
                last_jobs=now
                if terminal_jobs(os.environ.get("FR_RUNNER_POOL_JOB_PREFIX",""),workers):
                    if not final_saved:save(pool,prefix,"final")
                    print("RUNNER_POOL_WORKERS_STOPPED="+json.dumps(status),flush=True)
                    return
            if now-start>=deadline_seconds:
                if not final_saved:save(pool,prefix,"final")
                if final_saved:return
                raise TimeoutError("Runner pool deadline reached; snapshot retained")
            stop.wait(1)
    finally:
        stop.set();node.close();t.join(timeout=1);pool.db.close()

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--phase",required=True,choices=["crawl","db"])
    p.add_argument("--pool",required=True,type=Path)
    p.add_argument("--workers",type=int,default=int(os.getenv("FR_RUNNER_POOL_WORKERS","15")))
    p.add_argument("--deadline-seconds",type=int,default=19800)
    a=p.parse_args();run(a.phase,a.pool,a.workers,a.deadline_seconds)
