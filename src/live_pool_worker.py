"""Concurrent processing and immutable checkpoints, with a global durable barrier."""
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
import json,time,random,threading
from collections import deque
from release_policy import failure_budget_allows
from oidc_rpc import RPCTransientError

class IdleHelpers:
    """Borrow only unclaimed slots in the SAME worker executor."""
    def __init__(self, executor):
        self.executor = executor
        self.lock = threading.RLock()
        self.limit = self.running = self.peak = self.submitted = 0

    def configure(self, limit):
        with self.lock:
            self.limit = max(0, limit)
            return self.running

    def try_submit(self, fn, *args):
        with self.lock:
            if self.running >= self.limit:
                return None
            self.running += 1
            self.peak = max(self.peak, self.running)
            try:
                future = self.executor.submit(fn, *args)
            except BaseException:
                self.running -= 1
                raise
            self.submitted += 1
            def finished(_):
                with self.lock:
                    self.running -= 1
            future.add_done_callback(finished)
            return future

from human_report import diagnostic, summary

def execute(*,expected,threads,claim,pulse,process,publish,retry,stop_claim=lambda:False,batch_size=200,flush_seconds=45,allow_store_failures=False,assist_idle=False,pulse_interval=5.,rpc_grace_seconds=0.,rpc_retry_interval=5.,single_artifact=False,progress_pulse=None,retire_worker=lambda:False,cooldown_remaining=lambda:0.):
    active={};ready=[];published=failed=0;last_pulse=0.;last_flush=time.monotonic()
    status=None;upload=None;upload_rows=[];sequence=0;next_claim=0.0;empty_delay=0.25
    started=time.monotonic();idle=0.;claim_seconds=0.;peak_active=0
    cooldown_idle=0.;was_paused=False
    pulse_healthy=True;last_good_pulse=started;claim_failure_since=None
    upload_failure_since=None;next_upload=0.
    retry_queue=deque();retry_failure_since=None;next_retry=0.
    sealed=False;empty_claim=False
    # Diagnostic-only completion notices, piggybacked on the existing heartbeat.
    progress_pending=deque();progress_batch=[]
    # Publish in a separate thread so it does not block the eight compute slots.
    with ThreadPoolExecutor(max_workers=threads) as workers,ThreadPoolExecutor(max_workers=1) as uploader:
        helpers=IdleHelpers(workers)
        while True:
            now=time.monotonic()
            paused=stop_claim()
            if was_paused and not paused:next_claim=0.
            was_paused=paused
            # Retain an unsuccessful task's lease until its fenced retry
            # notification is acknowledged. A temporary transport outage
            # must not terminate the entire worker or discard other results.
            if retry_queue and now>=next_retry:
                lease,error=retry_queue[0]
                try:retry(lease,error)
                except RPCTransientError as exc:
                    stamp=time.monotonic()
                    if retry_failure_since is None:retry_failure_since=stamp
                    if not rpc_grace_seconds or stamp-retry_failure_since>=rpc_grace_seconds:raise
                    next_retry=stamp+rpc_retry_interval
                    diagnostic("POOL_RETRY_DEGRADED="+json.dumps({"store":lease.get("sid"),"error":str(exc)[:300]}), "工作池回報暫時中斷，將自動重試。")
                else:
                    retry_queue.popleft()
                    empty_claim=False
                    retry_failure_since=None;next_retry=0.
            if upload is not None and upload.done():
                try:
                    published+=upload.result()
                    upload_failure_since=None
                except Exception as exc:
                    if isinstance(exc,RPCTransientError) and rpc_grace_seconds:
                        stamp=time.monotonic()
                        if upload_failure_since is None:upload_failure_since=stamp
                        if stamp-upload_failure_since>=rpc_grace_seconds:raise
                        # Keep the identical artifact batch and sequence. Its previous
                        # commit may already have succeeded despite a lost HTTP reply.
                        next_upload=stamp+rpc_retry_interval
                        upload=None
                        diagnostic("POOL_PUBLISH_DEGRADED="+json.dumps({"error":str(exc)}), "成果已保留，等待工作池重新確認。")
                        continue
                    if single_artifact:
                        # Failed final upload: let the coordinator reassign unpublished leases.
                        raise
                    # Failed publication cannot keep all of its leases hostage.
                    # Fencing prevents requeueing any row already durably completed.
                    if allow_store_failures and ("HTTP 403" in str(exc) or "HTTP 401" in str(exc)):
                        raise
                    for lease,_ in upload_rows:
                        retry_queue.append((lease,exc))
                        failed+=1
                    diagnostic("POOL_PUBLISH_RETRY="+json.dumps({"rows":len(upload_rows),"error":str(exc)[:300]}), "成果提交未成功，將重新處理受影響的任務。")
                upload=None
                upload_rows=[]
            for future in [f for f in active if f.done()]:
                lease=active.pop(future)
                try:result=future.result()
                except Exception as exc:
                    failed+=1;retry_queue.append((lease,exc))
                    diagnostic("POOL_TASK_RETRY="+json.dumps({"store":lease.get("sid"),"error":str(exc)[:300]}))
                else:
                    ready.append((lease,result))
                    if progress_pulse is not None:
                        progress_pending.append(lease)
            # Retain bounded local results; immediately refill free compute slots.
            if not sealed and len(active)<threads and (single_artifact or len(ready)<batch_size*2) and not retry_queue and not retire_worker() and not stop_claim() and pulse_healthy and now>=next_claim:
                # Freeze helper admission while reserving slots for real stores.
                # Already-running helpers keep their slots until completion.
                borrowed=helpers.configure(0)
                claim_started=time.monotonic()
                free=max(0,threads-len(active)-borrowed)
                claim_degraded=False
                try:
                    leases=claim(free) if free else []
                    claim_failure_since=None
                except RPCTransientError as exc:
                    stamp=time.monotonic()
                    if claim_failure_since is None:claim_failure_since=stamp
                    if not rpc_grace_seconds or stamp-claim_failure_since>=rpc_grace_seconds:raise
                    diagnostic("POOL_CLAIM_DEGRADED="+json.dumps({"error":str(exc)}), "暫時無法領取新任務，將自動重試。")
                    claim_degraded=True;leases=[]
                claim_seconds+=time.monotonic()-claim_started
                if free:empty_claim=not claim_degraded and not leases
                if claim_degraded:next_claim=time.monotonic()+rpc_retry_interval
                elif leases:empty_delay=0.25;next_claim=0.0
                else:next_claim=now+empty_delay;empty_delay=min(5.,empty_delay*1.5)
                if len(leases)>free:
                    raise RuntimeError("Claim returned more stores than free slots")
                for lease in leases:
                    future=workers.submit(process,lease,helpers.try_submit) if assist_idle else workers.submit(process,lease)
                    active[future]=lease
                peak_active=max(peak_active,len(active))
                # Only unfilled slots are available for in-store help.
                helpers.configure(threads-len(active) if assist_idle else 0)
            # Poll global state independently of whether a claim was returned.
            # A transient DB heartbeat outage must not discard in-flight local results.
            # Stop new claims until the pool is reachable again, but keep flushing.
            interval=pulse_interval if pulse_healthy else rpc_retry_interval
            if (status is None and pulse_healthy) or now-last_pulse>=interval or (single_artifact and not sealed and (empty_claim or retire_worker()) and not active and not retry_queue and pulse_healthy):
                try:
                    if progress_pulse is None:
                        fresh=pulse()
                    else:
                        # Keep a stable batch across transient RPC failures. No extra RPC,
                        # no per-store wait, no change to claiming or final publication.
                        if not progress_batch:
                            for _ in range(min(256,len(progress_pending))):
                                progress_batch.append(progress_pending.popleft())
                        fresh=progress_pulse(progress_batch)
                        progress_batch=[]
                except RPCTransientError as exc:
                    last_pulse=time.monotonic()
                    if not rpc_grace_seconds or last_pulse-last_good_pulse>=rpc_grace_seconds:raise
                    pulse_healthy=False
                    diagnostic("POOL_PULSE_DEGRADED="+json.dumps({"error":str(exc),"outage_seconds":round(last_pulse-last_good_pulse,3)}), "工作池連線暫時中斷，暫停領取新任務。")
                else:
                    last_pulse=last_good_pulse=time.monotonic()
                    total=sum(int(fresh.get(k,0)) for k in ("pending","retry","running","local_done","completed","failed"))
                    if total!=expected:raise RuntimeError(f"Pool roster mismatch {total}/{expected}: {fresh}")
                    if not pulse_healthy:diagnostic("POOL_PULSE_RECOVERED","工作池連線已恢復。")
                    status=fresh;pulse_healthy=True

            if upload is None and upload_rows and now>=next_upload:
                upload=uploader.submit(publish,sequence,upload_rows)
            if single_artifact and not sealed and pulse_healthy and status is not None and not active and not retry_queue and not progress_pending and not progress_batch and (retire_worker() or (empty_claim and not stop_claim() and not any(status.get(k,0) for k in ("pending","retry")))):
                # Fresh empty claim plus status: no more work is available now.
                # This physical worker stops claiming permanently after sealing.
                sealed=True
                if ready:
                    sequence+=1;upload_rows=ready;ready=[]
                    upload=uploader.submit(publish,sequence,upload_rows)
            if not single_artifact and upload is None and not upload_rows and ready and (len(ready)>=batch_size or now-last_flush>=flush_seconds or not active or not pulse_healthy):
                chunk=ready[:batch_size];del ready[:len(chunk)]
                sequence+=1;last_flush=now
                upload_rows=chunk
                upload=uploader.submit(publish,sequence,chunk)
            if pulse_healthy and status is not None and not active and not ready and not retry_queue and not upload_rows and upload is None and ((single_artifact and sealed) or int(status.get("completed",0))+int(status.get("failed",0))==expected):
                globally_done=int(status.get("completed",0))+int(status.get("failed",0))==expected
                terminal_failed=int(status.get("failed",0)) if globally_done else 0
                if terminal_failed and (not allow_store_failures or not failure_budget_allows(terminal_failed,expected)):
                    raise RuntimeError(f"Terminal task failures; preserve published checkpoints: {status}")
                if terminal_failed:
                    diagnostic("POOL_ACCEPTED_PARTIAL="+json.dumps({"completed":expected-terminal_failed,"failed":terminal_failed,"expected":expected}), "已完成工作池，部分店家最終失敗；仍依原有成功率門檻判定。")
                report={"expected":expected,"committed":published,"retries":failed,"threads":threads,"peak_active":peak_active,"worker_seconds":round(time.monotonic()-started,3),"idle_seconds":round(idle,3),"cooldown_idle_seconds":round(cooldown_idle,3),"claim_seconds":round(claim_seconds,3)}
                if assist_idle: report.update(helper_tasks=helpers.submitted,peak_helpers=helpers.peak)
                message=f"【工作機成果】已提交 {published:,} 家｜處理重試 {failed:,} 次｜最高同時處理 {peak_active}/{threads} 家｜耗時 {report['worker_seconds']/60:.1f} 分鐘｜等待任務 {idle:.1f} 秒｜領取任務 {claim_seconds:.1f} 秒"
                diagnostic(("POOL_WORKER_COMPLETE=" if single_artifact else "POOL_GLOBAL_COMPLETE=")+json.dumps(report),message)
                summary(message)
                return report
            waiting=set(active)
            if upload is not None:waiting.add(upload)
            if waiting:wait(waiting,timeout=.25,return_when=FIRST_COMPLETED)
            else:
                before=time.monotonic()
                delay=1+random.random()*.25
                if paused:
                    # Honor the full upstream cooldown, wake promptly when it ends.
                    delay=min(delay,max(.01,cooldown_remaining()))
                elif not sealed and next_claim>before:
                    delay=min(delay,max(.01,next_claim-before))
                time.sleep(delay)
                elapsed=time.monotonic()-before;idle+=elapsed
                if paused:cooldown_idle+=elapsed
