"""Whole-store crawler, uploading sealed batches while all workers remain live."""
import json,os,time,uuid,shutil
from pathlib import Path
from raw_archive import FramedRawWriter
from dynamic_crawl import artifact,body_checksums,shared_identity,runtime_queue,verify_queue,validate_task_document
from crawl_queue import artifact_name
from crawl_transport import TransportPool
from distributed_crawl import public_ip,load_shared_discovery,ROOT
from worker_threads import MAX_WORKER_THREADS
from raw_capture import fetch_store_raw
from menu_core import global_limiter
from live_pool_worker import execute

def run(config,index,discovery_file):
    shared,digest,ids=shared_identity(discovery_file)
    queue=runtime_queue(shared);state=queue.read();verify_queue(state,shared,digest,ids)
    root=ROOT/"data"/f"live-crawl-{index}"
    root.mkdir(parents=True,exist_ok=False)
    discovered={s["store_uuid"]:s for s in shared["stores"]}
    owner=f"{index}-{uuid.uuid4().hex}"
    attempt=int(os.environ.get("GITHUB_RUN_ATTEMPT","1"))
    wave=int(os.environ.get("FR_CRAWL_WAVE","0"))
    transport=TransportPool();ip=public_ip();last=time.monotonic()
    def claim(n):
        jobs,_=queue.exchange(owner,index,n,{}, {})
        return [{**lease,"sid":sid} for kind,sid,key,lease in jobs if kind=="store" and key is None]
    def process(lease):
        sid=lease["sid"];folder=root/("store-"+lease["token"]);raw=folder/"raw";raw.mkdir(parents=True)
        start=time.monotonic()
        try:
            result=fetch_store_raw(discovered[sid],raw,session_factory=transport.session)
            if result.get("success") is not True:raise RuntimeError(result.get("error","Incomplete store"))
            if result.get("catalog_deferred") or result.get("catalog_deferred_children"):raise ValueError("Deferred store")
            checks=body_checksums(raw);result["crawl_elapsed_ms"]=max(1,round((time.monotonic()-start)*1000));result["crawl_api_requests"]=len(checks)
            doc={"run_id":state["run_id"],"source_sha":state["source_sha"],"epoch":state["epoch"],"store_uuid":sid,"token":lease["token"],"worker":index,"store":result,"responses":checks}
            validate_task_document(doc,state,sid,lease,checks)
            with FramedRawWriter(folder/"frames.zst") as writer:
                writer.add_store_group(sid,((name,(raw/name).read_bytes(),checks[name]) for name in sorted(checks,key=lambda x:(x!=result.get("response_path"),x))))
                meta=writer.finalize()["index"]
            (folder/"index.json").write_text(json.dumps(meta));(folder/"task.json").write_text(json.dumps(doc,ensure_ascii=False))
            shutil.rmtree(raw);return folder
        except Exception as exc:
            # Keep unsuccessful HTTP evidence for audit, not as a completed store.
            failed_dir=root/"failed-evidence"
            failed_dir.mkdir(exist_ok=True)
            (folder/"error.json").write_text(json.dumps({"store_uuid":sid,"lease":lease["token"],"reason":str(exc)[:1000]},ensure_ascii=False))
            folder.rename(failed_dir/folder.name)
            raise
    def publish(seq,rows):
        nonlocal last
        # Artifact names are unique across all GitHub attempts/recovery waves.
        serial=attempt*1000000+wave*10000+seq
        name=f"fr-worker-{state['epoch']}-{index}-w{serial:02d}"
        target=root/("batch-"+str(serial));tasks=target/"tasks";tasks.mkdir(parents=True)
        records={};req=0
        with FramedRawWriter(target/"worker.frames.zst") as writer:
            for lease,folder in rows:
                sid=lease["sid"];doc=json.loads((folder/"task.json").read_text());records[sid]=lease["token"];req+=len(doc["responses"])
                idx=json.loads((folder/"index.json").read_text());writer.append_verified_worker_frames(folder/"frames.zst",idx,doc["responses"])
                d=tasks/artifact_name(state,sid,lease);d.mkdir();shutil.copyfile(folder/"task.json",d/"task.json")
            idx=writer.finalize()["index"]
        (target/"worker.index.json").write_text(json.dumps({"format":"fr-worker-frames-v1","stores":idx["stores"]}))
        identity={k:state[k] for k in ("run_id","source_sha","epoch")}
        (target/"batch.json").write_text(json.dumps({**identity,"worker":index,"wave":serial,"owner":owner,"name":name,"records":records,"sections":{}}))
        now=time.monotonic()
        (target/"summary.json").write_text(json.dumps({**identity,"shard_index":index,"wave":serial,"public_ip":ip,"thread_limit":MAX_WORKER_THREADS,"completed":len(records),"sections_completed":0,"artifact_uploads":1,"api":{"requests":req},"timing":{"worker_seconds":now-last}}))
        last=now
        result=artifact("upload",name,target)
        if not result or not result.get("id"):raise RuntimeError("Artifact upload not durable")
        queue.finalize_batch(owner,records,{},result["id"],name)
        for _,folder in rows:shutil.rmtree(folder)
        shutil.rmtree(target)
        print("LIVE_CRAWL_CHECKPOINT="+json.dumps({"worker":index,"batch":serial,"stores":len(records),"artifact_id":result["id"]}),flush=True)
        return len(records)
    began=time.monotonic()
    try:
        return execute(expected=len(ids),threads=MAX_WORKER_THREADS,claim=claim,pulse=lambda:queue.pulse(index,owner),process=process,publish=publish,
            retry=lambda lease,error:queue.retry_store(index,owner,lease["sid"],lease["token"],error),
            stop_claim=lambda:global_limiter.snapshot()["cooldown_remaining_seconds"]>0,allow_store_failures=True)
    finally:
        transport.close()
        evidence=root/"failed-evidence"
        if evidence.is_dir() and any(evidence.iterdir()):
            artifact("upload",f"fr-failed-evidence-{state['epoch']}-{index}-a{attempt}-w{wave}",evidence)
        print("LIVE_CRAWL_WORKER_END="+json.dumps({"worker":index+1,"seconds":round(time.monotonic()-began,2),"api":global_limiter.snapshot(),"sb_queue":queue.metrics()}),flush=True)
