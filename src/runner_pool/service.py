"""One coordinator Runner per live stage; signal and save only at stage exit."""
import argparse,concurrent.futures,json,os,signal,sqlite3,subprocess,sys,tempfile,threading,time,uuid
from pathlib import Path
from .network import Peer
from .runtime import artifact,context,publish_signal,recover_signal
from .storage import Pool
from human_report import diagnostic, enabled, pool_report, summary, processed_count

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
        diagnostic("RUNNER_POOL_SNAPSHOT="+json.dumps({"name":f"{prefix}-{label}","artifact_id":result["id"],"status":pool.status(),"bytes":p.stat().st_size}))

REPORT_INTERVAL_SECONDS=600

class PoolReporter:
    def __init__(self,phase,pool,total,workers,start):
        self.phase,self.pool,self.total,self.workers=phase,pool,total,workers
        self.start=start;self.last_at=start;self.last_done=0;self.initial_done=0
    def baseline(self,status):
        self.initial_done=self.last_done=processed_count(self.phase,status)
    def due(self,now):
        return now-self.last_at>=REPORT_INTERVAL_SECONDS
    def emit(self,active,*,now=None,ending=None,registry=None):
        now=time.monotonic() if now is None else now
        status,outcomes=self.pool.report_snapshot()
        message=pool_report(self.phase,status,self.total,active,self.workers,now-self.start,
                            self.initial_done,self.last_done,now-self.last_at,outcomes)
        if self.phase=="crawl" and registry is not None:
            from .telemetry import format_report
            try:message+="\n"+format_report(registry.get("crawl_telemetry",[]),self.workers)
            except Exception:pass
        if ending:message=f"【{ending}】\n"+message
        payload={"status":status}
        if registry is not None:
            if ending:
                # Preserve the existing complete terminal machine record.
                payload.update(registry)
            else:
                from .telemetry import abnormal_rows
                payload.update(active_count=len(registry.get("active",{})),
                               finished_count=len(registry.get("finished",[])),
                               peak_admitted=registry.get("peak_admitted",0),
                               revoked=registry.get("revoked",[]),
                               crawl_telemetry=abnormal_rows(registry.get("crawl_telemetry",[])))
        if ending:payload["ending"]=ending
        if not enabled():print(message,flush=True)
        title=None if ending else message.split("\n",1)[0].split("｜",1)[0]
        diagnostic("RUNNER_POOL_REPLACEMENT_STATUS="+json.dumps(payload),message,group=title)
        if ending:summary(message,force=True)
        self.last_at=now;self.last_done=processed_count(self.phase,status)
    def periodic(self,active,now,registry=None):
        if not self.due(now):return
        try:self.emit(active,now=now,registry=registry)
        except Exception as exc:
            self.last_at=now
            print("RUNNER_POOL_REPORT_FAILED="+repr(exc),flush=True)
    def finish(self,active,normal,registry=None):
        # Reporting must not hide the original failure or change exit status.
        try:self.emit(active,ending="正常結束" if normal else "異常結束",registry=registry)
        except Exception as exc:
            print("RUNNER_POOL_FINAL_REPORT_FAILED="+repr(exc),flush=True)

def terminal_jobs(prefix,expected_workers):
    if not prefix or not os.environ.get("GH_TOKEN"):return False
    path=f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{os.environ['GITHUB_RUN_ID']}/jobs?filter=latest&per_page=100"
    p=subprocess.run(["gh","api",path,"--paginate","--jq",".jobs[] | [.name,.status] | @tsv"],
                     capture_output=True,text=True,timeout=30)
    if p.returncode:return False
    rows=[line.split("\t") for line in p.stdout.splitlines()]
    selected=[r for r in rows if len(r)==2 and r[0].startswith(prefix)]
    return len(selected)==expected_workers and all(r[1]=="completed" for r in selected)

def replacement_jobs(prefix):
    if not prefix or not os.environ.get("GH_TOKEN"):raise RuntimeError("Missing replacement job prefix/token")
    path=f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{os.environ['GITHUB_RUN_ID']}/jobs?filter=latest&per_page=100"
    p=subprocess.run(["gh","api",path,"--paginate","--jq",".jobs[] | [.name,.status,(if .conclusion == \"success\" and any(.steps[]?; .conclusion == \"failure\") then \"failure\" else .conclusion end)] | @tsv"],capture_output=True,text=True,timeout=30)
    if p.returncode:raise RuntimeError("Worker job status query failed")
    import re
    rows={}
    for line in p.stdout.splitlines():
        fields=line.split("\t")
        if len(fields)<2:continue
        m=re.fullmatch(re.escape(prefix)+r"(\d+) / 第 (\d+) 台",fields[0])
        if m:rows[(int(m[1]),int(m[2]))]=(fields[1],fields[2] if len(fields)>2 else "")
    return rows

def startup_failed_slots(rows, snapshot):
    """Distinct logical slots that failed before any worker was admitted."""
    if snapshot.get("history") or snapshot.get("active"):
        return set()
    return {slot for (slot, generation), (status, conclusion) in rows.items()
            if status == "completed" and conclusion in ("failure", "timed_out")}


def startup_handoff_slots(phase, rows, snapshot, workers, *, frt=False):
    """Only pre-admission startup failures trigger early coordinator handoff.

    Preserve the existing DB threshold. For FRT crawl, require all logical
    slots' first physical workers to fail and no worker ever admitted in
    this wave. API throttling occurs after admission and cannot trigger it.
    """
    if phase == "db":
        failed = startup_failed_slots(rows, snapshot)
        return failed if len(failed) >= min(3, workers) else set()
    if phase != "crawl" or not frt:
        return set()
    first = {(slot, gen): result for (slot, gen), result in rows.items()
             if gen == 1 and 1 <= slot <= workers}
    failed = startup_failed_slots(first, snapshot)
    return failed if failed == set(range(1, workers+1)) else set()


def run_replacement(phase,pool,prefix,run_id,attempt,workers,deadline_seconds):
    from .replacement import Coordinator,mark_empty,mark_wave_stop,identity as physical_identity
    generations=int(os.environ["FR_RUNNER_POOL_GENERATIONS"])
    if not 1<=workers<=15 or generations<1:raise ValueError("Invalid replacement layout")
    c=None;start=time.monotonic()
    total=sum(pool.status().values());last_jobs=0;final_saved=False
    final_at=None;draining=False;handoff_saved=False
    reporter=PoolReporter(phase,pool,total,workers,start)
    try:
        c=Coordinator(pool,phase,run_id,attempt)
        recovery=int(os.environ.get("GITHUB_RUN_ATTEMPT","1"))>1 or int(os.environ.get("FR_CRAWL_WAVE" if phase=="crawl" else "FR_DB_WAVE","0"))>0
        if recovery:
            from .recover_artifacts import reconcile
            if os.environ.get("FR_RUNNER_POOL_PREPARED")!="1" or int(os.environ.get("GITHUB_RUN_ATTEMPT","1"))>1:
                reconcile(pool)
            # Infrastructure failure must not consume the store's API retry budget.
            for slot in range(1,workers+1):
                pool.dispatch(0,uuid.uuid4().hex,"requeue_worker",{"worker":slot})
        else:
            pool.dispatch(0,uuid.uuid4().hex,"requeue",{})
        reporter.baseline(pool.status())
        c.start()
        diagnostic("RUNNER_POOL_READY="+json.dumps({"phase":phase,"tasks":total,"workers":workers,"reserved_generations":generations}), f"工作池已建立：共 {total:,} 家店，預計由 {workers} 台工作機處理。")
        while True:
            now=time.monotonic();c.registry.reap(now)
            status=pool.status()
            if sum(status.values())!=total:raise RuntimeError("Task roster changed")
            # Reserve time for in-flight work and the single final artifact per worker.
            # Short synthetic deadlines keep their existing behavior.
            if deadline_seconds>1800 and not final_saved and not draining and now-start>=deadline_seconds-1200 and not c.registry.terminal():
                c.registry.begin_drain();draining=True
                mark_wave_stop(prefix,"drain")
                diagnostic("RUNNER_POOL_DRAIN_START","本輪即將到期，停止領取新任務，工作機保存成果後接續。")
            if draining and not final_saved and not status.get("running",0) and not status.get("local_done",0):
                snapshot=c.registry.snapshot()
                if set(snapshot["active"])<=set(snapshot["finished"]) and not c.registry.terminal():
                    save(pool,prefix,"checkpoint-000001")
                    diagnostic("RUNNER_POOL_DRAIN_SAVED","本輪成果已保存，剩餘店家交由下一輪處理。")
                    handoff_saved=True
                    return
            terminal=not any(status.get(k,0) for k in ("pending","retry","running","local_done"))
            if terminal and not final_saved:
                save(pool,prefix,"final");mark_empty(prefix);final_saved=True;final_at=time.monotonic()
                diagnostic("RUNNER_POOL_EMPTY_STOP_REPLACEMENT="+json.dumps(status), "全部任務已結案，最後備份已保存，不再啟動替補。")
            if now-last_jobs>=10:
                last_jobs=now
                try:rows=replacement_jobs(os.environ["FR_RUNNER_POOL_JOB_PREFIX"])
                except (RuntimeError,OSError,subprocess.TimeoutExpired) as exc:
                    diagnostic("RUNNER_POOL_JOB_STATUS_RETRY="+str(exc)[:200],"暫時無法取得工作機狀態，將自動重試。")
                    rows={}
                snapshot=c.registry.snapshot()
                for slot,physical in snapshot["active"].items():
                    _,gen=physical_identity(physical)
                    if rows.get((slot,gen),("", ""))[0]=="completed":
                        c.registry.retire(slot,gen,"worker job terminated")
                # Startup-wide infrastructure failure: freeze admission,
                # preserve SQLite state, and use the existing recovery wave.
                frt_crawl=phase=="crawl" and os.environ.get("GITHUB_REPOSITORY")=="fafagoback/FoodRadar-TW"
                if rows and (phase=="db" or frt_crawl) and not final_saved and not draining and not c.registry.terminal():
                    with c.registry.lock:
                        failed_slots=startup_handoff_slots(
                            phase,rows,c.registry.snapshot(),workers,
                            frt=os.environ.get("GITHUB_REPOSITORY")=="fafagoback/FoodRadar-TW")
                        if failed_slots:
                            c.registry.begin_drain()
                            draining=True
                    if draining:
                        mark_wave_stop(prefix,"drain")
                        diagnostic("RUNNER_POOL_STARTUP_HANDOFF="+json.dumps({"phase":phase,"failed_slots":sorted(failed_slots)}),
                                   "工作池啟動失敗且尚未有工作機連線，停止本輪補機並保存工作池，交由新中央伺服器接手。")
                        continue
                if len(rows)==workers*generations and all(v[0]=="completed" for v in rows.values()):
                    # A last submission can commit while GitHub job status is queried.
                    # Recheck before treating exhausted jobs as an incomplete pool.
                    if not final_saved and c.registry.terminal():continue
                    if not final_saved:
                        save(pool,prefix,"checkpoint-000001")
                        raise RuntimeError("All same-Run Runner slots exhausted; unfinished pool saved for recovery")
                    return
            if not final_saved and reporter.due(now):
                snapshot=c.registry.snapshot()
                reporter.periodic(len(snapshot["active"]),now,registry=snapshot)
            if final_saved and now-final_at>=120:
                # All admitted workers can see the terminal state and any late
                # candidate reads the durable empty marker without using UDP.
                if set(c.registry.snapshot()["active"])<=set(c.registry.snapshot()["finished"]):return
                # The verified final snapshot and durable empty marker are the
                # completion authority. Keep individual failed jobs red, but
                # do not fail the coordinator solely for an absent last ACK.
                diagnostic("RUNNER_POOL_FINAL_ACK_MISSING="+json.dumps(c.registry.snapshot()),"部分工作機尚未回報結束；最後備份已保存。")
                return
            if now-start>=deadline_seconds:
                if final_saved:return
                if not draining and deadline_seconds>1800:mark_wave_stop(prefix,"drain")
                if c.registry.terminal():continue
                save(pool,prefix,"checkpoint-000001")
                raise TimeoutError("Runner pool deadline reached; snapshot retained")
            time.sleep(1)
    finally:
        normal=(final_saved or handoff_saved) and sys.exc_info()[0] is None
        try:
            if c is not None:c.close()
        finally:
            snapshot=c.registry.snapshot() if c is not None else {"active":{}}
            reporter.finish(len(snapshot["active"]),normal and sys.exc_info()[0] is None,registry=snapshot)

def run(phase,path,workers,deadline_seconds):
    run_id,attempt,actual_phase=file_identity(path)
    if phase!=actual_phase:raise ValueError("Wrong pool phase")
    from pool_identity import identity
    if identity({"pool_run_id":run_id,"pool_attempt":attempt})!=(run_id,attempt):
        raise ValueError("Wrong pool run")
    prefix,scope=context(phase,run_id,attempt)
    pool=Pool(path,run_id,attempt,phase)
    if os.getenv("FR_RUNNER_POOL_REPLACEMENT")=="1":
        try:return run_replacement(phase,pool,prefix,run_id,attempt,workers,deadline_seconds)
        finally:pool.db.close()
    total=sum(pool.status().values())
    if total<=0:raise RuntimeError("Empty pool")
    stop=threading.Event()
    start=time.monotonic();reporter=PoolReporter(phase,pool,total,workers,start)
    # Reruns may start with a durable snapshot from a stopped coordinator.
    # Every old, unfinished lease is fenced off before the new coordinator starts.
    node=None
    try:
        pool.dispatch(0,uuid.uuid4().hex,"requeue",{})
        reporter.baseline(pool.status())
        node=Peer(0,scope,Path(tempfile.mkdtemp(prefix="fr-runner-coordinator-")),pool.dispatch)
        publish_signal(prefix,0,node.dir)
    except BaseException:
        try:
            if node is not None:node.close()
        finally:
            reporter.finish(0,False)
            pool.db.close()
        raise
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
    last_jobs=start;final_saved=False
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
            if not final_saved and reporter.due(now):
                reporter.periodic(sum(node.direct_live(i) for i in range(1,workers+1)),now)
            if now-last_jobs>=(5 if final_saved else 30):
                last_jobs=now
                if terminal_jobs(os.environ.get("FR_RUNNER_POOL_JOB_PREFIX",""),workers):
                    if not final_saved:
                        save(pool,prefix,"checkpoint-000001")
                        raise RuntimeError("Workers stopped with unfinished tasks; snapshot retained")
                    print("RUNNER_POOL_WORKERS_STOPPED="+json.dumps(status),flush=True)
                    return
            if now-start>=deadline_seconds:
                if not final_saved:save(pool,prefix,"checkpoint-000001")
                if final_saved:return
                raise TimeoutError("Runner pool deadline reached; snapshot retained")
            stop.wait(1)
    finally:
        normal=final_saved and sys.exc_info()[0] is None
        active=sum(node.direct_live(i) for i in range(1,workers+1))
        try:stop.set();node.close();t.join(timeout=1)
        finally:
            reporter.finish(active,normal and sys.exc_info()[0] is None)
            pool.db.close()

if __name__=="__main__":
    def terminated(signum,frame):
        raise SystemExit(128+signum)
    signal.signal(signal.SIGTERM,terminated)
    p=argparse.ArgumentParser()
    p.add_argument("--phase",required=True,choices=["crawl","db"])
    p.add_argument("--pool",required=True,type=Path)
    p.add_argument("--workers",type=int,default=int(os.getenv("FR_RUNNER_POOL_WORKERS","15")))
    p.add_argument("--deadline-seconds",type=int,default=19800)
    a=p.parse_args();run(a.phase,a.pool,a.workers,a.deadline_seconds)
