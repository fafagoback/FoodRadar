"""DB worker: compute locally, compress and publish one final Artifact."""
import hashlib,json,os,shutil,time
from pathlib import Path
from datetime import datetime
import zstandard as zstd
from db_task_pool import DBTaskPool
from oidc_rpc import RPCTransientError
from dynamic_input import load_inputs,StoreInput
from dynamic_crawl import artifact
from live_pool_worker import execute
from human_report import diagnostic
from db_worker import compute_task,ROOT
from pool_identity import identity

def run(index,plan):
    pool_run,pool_attempt=identity(plan)
    pool=DBTaskPool(plan=plan)
    indices,old=load_inputs(plan);inputs=StoreInput(plan,indices,old)
    prior=plan.get("previous");retention=datetime.fromisoformat(plan["retention_at"])
    root=ROOT/"data"/f"live-db-{index}";root.mkdir(parents=True,exist_ok=False)
    attempt=int(os.environ.get("GITHUB_RUN_ATTEMPT","1"));wave=int(os.environ.get("FR_DB_WAVE","0"))
    actual=os.environ["GITHUB_RUN_ID"]
    generation=int(os.environ.get("FR_RUNNER_POOL_GENERATION","1"))
    if os.getenv("FR_RUNNER_POOL_REPLACEMENT")=="1":pool._rpc_client.connect()
    def claim(n):
        rows=[]
        def legacy_claim():
            for _ in range(n):
                try:row=pool.claim(index,"").get("claimed")
                except RPCTransientError:
                    if rows:break
                    raise
                if not row:break
                yield row
        for row in (pool.claim_available(index,n) if os.getenv("FR_QUEUE_BACKEND")=="runner" else legacy_claim()):
            if row["store_uuid"] not in plan["weights"] or row["source"].get("source_run_id")!=pool_run:
                raise ValueError("Claim outside immutable DB plan")
            rows.append({**row,"sid":row["store_uuid"]})
        return rows
    def process(lease):
        sid=lease["sid"];folder=root/("store-"+lease["lease_token"]);folder.mkdir()
        try:
            result=compute_task(sid,plan["selected_batches"],indices,{},prior,retention_at=retention,inputs=inputs)
            if result["store_uuid"]!=sid or (result["shop"] and result["shop"][0]["store_uuid"]!=sid):raise ValueError("Cross-store result")
            shop=result.pop("shop")
            if shop:
                raw=json.dumps({"store_uuid":sid,"shop":shop},ensure_ascii=False,separators=(",",":")).encode()
                (folder/"shop.json").write_bytes(raw)
                result["frame"]=True
            else:result["frame"]=None
            (folder/"result.json").write_text(json.dumps(result,ensure_ascii=False,separators=(",",":")))
            return folder
        except Exception:
            shutil.rmtree(folder,ignore_errors=True);raise
    uploaded={}
    def publish(seq,rows):
        # Reuse the durable checkpoint after a transient finalize failure.
        # Never re-upload or requeue it solely because the RPC reply was lost.
        if seq in uploaded:
            name,target,records,artifact_id=uploaded[seq]
            pool.finalize_batch(index,name,records)
            for _,folder in rows:shutil.rmtree(folder)
            shutil.rmtree(target)
            del uploaded[seq]
            diagnostic("LIVE_DB_CHECKPOINT="+json.dumps({"worker":index,"stores":len(records),"artifact":name,"artifact_id":artifact_id}))
            return len(records)
        suffix=f"-g{generation}" if os.getenv("FR_RUNNER_POOL_REPLACEMENT")=="1" else ""
        name=f"frt-db-output-{pool_run}-{index:02d}-r{actual}-a{attempt}-w{wave}{suffix}-b{seq:04d}"
        target=root/("batch-"+str(seq));target.mkdir();records=[]
        compressor=zstd.ZstdCompressor(level=9)
        with (target/"stores.jsonl.zst").open("wb") as out,(target/"state.frames.zst").open("wb") as frames:
            with zstd.ZstdCompressor(level=3).stream_writer(out,closefd=False) as stream:
                for lease,folder in rows:
                    result=json.loads((folder/"result.json").read_text())
                    if result["frame"]:
                        raw=(folder/"shop.json").read_bytes()
                        frame=compressor.compress(raw)
                        result["frame"]=[frames.tell(),len(frame),hashlib.sha256(raw).hexdigest(),hashlib.sha256(frame).hexdigest()]
                        frames.write(frame)
                    data=(json.dumps(result,ensure_ascii=False,separators=(",",":"))+"\n").encode();stream.write(data)
                    records.append({"store_uuid":lease["sid"],"token":lease["lease_token"],"sha256":hashlib.sha256(data).hexdigest()})
        (target/"finalize.json").write_text(json.dumps({"worker":index,"artifact":name,"source_run_id":pool_run,"stores":records,"failed":[]}))
        result=artifact("upload",name,target)
        if not result or not result.get("id"):raise RuntimeError("DB Artifact upload not durable")
        uploaded[seq]=(name,target,records,result["id"])
        pool.finalize_batch(index,name,records)
        del uploaded[seq]
        for _,folder in rows:shutil.rmtree(folder)
        shutil.rmtree(target)
        diagnostic("LIVE_DB_CHECKPOINT="+json.dumps({"worker":index,"stores":len(records),"artifact":name,"artifact_id":result["id"]}))
        return len(records)
    report=execute(expected=plan["stores"],threads=8,claim=claim,pulse=lambda:pool.pulse(index),process=process,publish=publish,
        retry=lambda lease,error:pool.retry_store(index,lease["sid"],lease["lease_token"],error),pulse_interval=30.,rpc_grace_seconds=240.,single_artifact=True,
        retire_worker=lambda:bool(getattr(getattr(pool,'_rpc_client',None),'wave_draining',False)),
        progress_pulse=(lambda leases:pool.pulse(index,local_done=leases)) if os.getenv("FR_QUEUE_BACKEND")=="runner" else None)

    if os.getenv("FR_RUNNER_POOL_REPLACEMENT")=="1":pool._rpc_client.complete_worker()
    return report
