"""Concurrent processing and immutable checkpoints, with a global durable barrier."""
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
import json,time,random
from collections import deque
from release_policy import failure_budget_allows

def execute(*,expected,threads,claim,pulse,process,publish,retry,stop_claim=lambda:False,batch_size=200,flush_seconds=45,allow_store_failures=False):
    active={};ready=[];published=failed=0;last_pulse=0.;last_flush=time.monotonic()
    status=None;upload=None;upload_rows=[];sequence=0;next_claim=0.0;empty_delay=0.25
    started=time.monotonic();idle=0.;claim_seconds=0.;peak_active=0
    # Publish in a separate thread so it does not block the eight compute slots.
    with ThreadPoolExecutor(max_workers=threads) as workers,ThreadPoolExecutor(max_workers=1) as uploader:
        while True:
            now=time.monotonic()
            if upload is not None and upload.done():
                try:
                    published+=upload.result()
                except Exception as exc:
                    # Failed publication cannot keep all of its leases hostage.
                    # Fencing prevents requeueing any row already durably completed.
                    if allow_store_failures and ("HTTP 403" in str(exc) or "HTTP 401" in str(exc)):
                        raise
                    for lease,_ in upload_rows:
                        retry(lease,exc)
                        failed+=1
                    print("POOL_PUBLISH_RETRY="+json.dumps({"rows":len(upload_rows),"error":str(exc)[:300]}),flush=True)
                upload=None
                upload_rows=[]
            for future in [f for f in active if f.done()]:
                lease=active.pop(future)
                try:result=future.result()
                except Exception as exc:
                    failed+=1;retry(lease,exc)
                    print("POOL_TASK_RETRY="+json.dumps({"store":lease.get("sid"),"error":str(exc)[:300]}),flush=True)
                else:ready.append((lease,result))
            # Retain bounded local results; immediately refill free compute slots.
            if len(active)<threads and len(ready)<batch_size*2 and not stop_claim() and now>=next_claim:
                claim_started=time.monotonic()
                leases=claim(threads-len(active))
                claim_seconds+=time.monotonic()-claim_started
                if leases:empty_delay=0.25;next_claim=0.0
                else:next_claim=now+empty_delay;empty_delay=min(5.,empty_delay*1.5)
                for lease in leases:
                    active[workers.submit(process,lease)]=lease
                peak_active=max(peak_active,len(active))
            # Poll global state independently of whether a claim was returned.
            if status is None or now-last_pulse>=5:
                status=pulse();last_pulse=now
                total=sum(int(status.get(k,0)) for k in ("pending","retry","running","local_done","completed","failed"))
                if total!=expected:raise RuntimeError(f"Pool roster mismatch {total}/{expected}: {status}")

            if upload is None and ready and (len(ready)>=batch_size or now-last_flush>=flush_seconds or not active):
                chunk=ready[:batch_size];del ready[:len(chunk)]
                sequence+=1;last_flush=now
                upload_rows=chunk
                upload=uploader.submit(publish,sequence,chunk)
            if not active and not ready and upload is None and int(status.get("completed",0))+int(status.get("failed",0))==expected:
                terminal_failed=int(status.get("failed",0))
                if terminal_failed and (not allow_store_failures or not failure_budget_allows(terminal_failed,expected)):
                    raise RuntimeError(f"Terminal task failures; preserve published checkpoints: {status}")
                if terminal_failed:
                    print("POOL_ACCEPTED_PARTIAL="+json.dumps({"completed":expected-terminal_failed,"failed":terminal_failed,"expected":expected}),flush=True)
                report={"expected":expected,"committed":published,"retries":failed,"threads":threads,"peak_active":peak_active,"worker_seconds":round(time.monotonic()-started,3),"idle_seconds":round(idle,3),"claim_seconds":round(claim_seconds,3)}
                print("POOL_GLOBAL_COMPLETE="+json.dumps(report),flush=True)
                return report
            waiting=set(active)
            if upload is not None:waiting.add(upload)
            if waiting:wait(waiting,timeout=.25,return_when=FIRST_COMPLETED)
            else:
                before=time.monotonic();time.sleep(1+random.random()*.25);idle+=time.monotonic()-before
