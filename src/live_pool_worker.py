"""Concurrent processing and immutable checkpoints, with a global durable barrier."""
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
import json,time,random
from collections import deque

def execute(*,expected,threads,claim,pulse,process,publish,retry,stop_claim=lambda:False,batch_size=200,flush_seconds=45):
    active={};ready=[];published=failed=0;last_pulse=0.;last_flush=time.monotonic()
    status=None;upload=None;sequence=0;next_claim=0.0;empty_delay=0.25
    # Publish in a separate thread so it does not block the eight compute slots.
    with ThreadPoolExecutor(max_workers=threads) as workers,ThreadPoolExecutor(max_workers=1) as uploader:
        while True:
            now=time.monotonic()
            if upload is not None and upload.done():
                published+=upload.result()
                upload=None
            for future in [f for f in active if f.done()]:
                lease=active.pop(future)
                try:result=future.result()
                except Exception as exc:
                    failed+=1;retry(lease,exc)
                    print("POOL_TASK_RETRY="+json.dumps({"store":lease.get("sid"),"error":str(exc)[:300]}),flush=True)
                else:ready.append((lease,result))
            # Retain bounded local results; immediately refill free compute slots.
            if len(active)<threads and len(ready)<batch_size*2 and not stop_claim() and now>=next_claim:
                leases=claim(threads-len(active))
                if leases:empty_delay=0.25;next_claim=0.0
                else:next_claim=now+empty_delay;empty_delay=min(5.,empty_delay*1.5)
                for lease in leases:
                    active[workers.submit(process,lease)]=lease
            # Poll global state independently of whether a claim was returned.
            if status is None or now-last_pulse>=5:
                status=pulse();last_pulse=now
                total=sum(int(status.get(k,0)) for k in ("pending","retry","running","local_done","completed","failed"))
                if total!=expected:raise RuntimeError(f"Pool roster mismatch {total}/{expected}: {status}")

            if upload is None and ready and (len(ready)>=batch_size or now-last_flush>=flush_seconds or not active):
                chunk=ready[:batch_size];del ready[:len(chunk)]
                sequence+=1;last_flush=now
                upload=uploader.submit(publish,sequence,chunk)
            if not active and not ready and upload is None and int(status.get("completed",0))+int(status.get("failed",0))==expected:
                if int(status.get("failed",0)):
                    raise RuntimeError(f"Terminal task failures; preserve published checkpoints: {status}")
                print("POOL_GLOBAL_COMPLETE="+json.dumps({"expected":expected,"committed":published,"retries":failed}),flush=True)
                return {"committed":published,"retries":failed}
            waiting=set(active)
            if upload is not None:waiting.add(upload)
            if waiting:wait(waiting,timeout=.25,return_when=FIRST_COMPLETED)
            else:time.sleep(1+random.random()*.25)
