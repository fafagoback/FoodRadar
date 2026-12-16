"""Whole-store crawler: one final compressed Artifact per physical worker."""
import json,os,time,uuid,shutil,threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from raw_archive import FramedRawWriter
from dynamic_crawl import artifact,body_checksums,shared_identity,runtime_queue,validate_task_document
from crawl_queue import artifact_name
from crawl_transport import TransportPool
from distributed_crawl import public_ip,load_shared_discovery,ROOT
from worker_threads import MAX_WORKER_THREADS
from raw_capture import fetch_store_raw
from menu_core import global_limiter
from live_pool_worker import execute
from oidc_rpc import RPCTransientError

def run(config,index,discovery_file):
    shared,digest,ids=shared_identity(discovery_file)
    queue=runtime_queue(shared)
    deadline=time.monotonic()+480
    while True:
        try:
            state=queue.verify_roster(shared["source_sha"],digest[:16],ids)
            break
        except RPCTransientError:
            if time.monotonic()>=deadline:raise
            time.sleep(3)
    root=ROOT/"data"/f"live-crawl-{index}"
    root.mkdir(parents=True,exist_ok=False)
    discovered={s["store_uuid"]:s for s in shared["stores"]}
    owner=f"{index}-{uuid.uuid4().hex}"
    attempt=int(os.environ.get("GITHUB_RUN_ATTEMPT","1"))
    wave=int(os.environ.get("FR_CRAWL_WAVE","0"))
    generation=int(os.environ.get("FR_RUNNER_POOL_GENERATION","1"))
    artifact_wave=wave*1000+generation if os.getenv("FR_RUNNER_POOL_REPLACEMENT")=="1" else wave
    transport=TransportPool();ip=public_ip();last=time.monotonic()
    global_limiter.stop_on_access_rejection=True
    policy=None
    rate_config=config.get("crawl_rate")
    if config.get("project")=="frt" and rate_config:
        from crawl_rate_policy import install
        client=getattr(queue,"_rpc_client",None)
        uses_registry=bool(getattr(client,"replacement",None))
        inherited=client.post("crawl_rate_state",{}) if uses_registry else {}
        policy=install(global_limiter,rate_config,inherited,
                       replacement=(generation>1 or wave>0 or attempt>1),
                       publish=(lambda state:client.post("crawl_rate_state",{"state":state})) if uses_registry else None)
        transport.response_hook=policy.remember_response
    if os.getenv('FR_QUEUE_BACKEND')=='runner':
        queue._rpc_client.crawl_telemetry=global_limiter.snapshot
    previous_api={};previous_queue={}
    timing_lock=threading.Lock()
    totals={"compression_cpu_wall_sum_seconds":0.0,"artifact_upload_seconds":0.0,"claim_seconds":0.0,"artifact_uploads":0}
    report={}
    def claim(n):
        began=time.monotonic()
        try:
            jobs,_=queue.exchange(owner,index,n,{}, {})
        finally:
            totals["claim_seconds"]+=time.monotonic()-began
        return [{**lease,"sid":sid} for kind,sid,key,lease in jobs if kind=="store" and key is None]
    def process(lease, helper_submit=None):
        sid=lease["sid"];folder=root/("store-"+lease["token"]);raw=folder/"raw";raw.mkdir(parents=True)
        start=time.monotonic()
        try:
            if global_limiter.access_stopped() is True:raise RuntimeError("worker access stopped")
            result=fetch_store_raw(discovered[sid],raw,session_factory=transport.session,
                                   catalog_options={"grouped_catalog": config.get("catalog_grouping",False) is True,
                                                    "helper_submit": helper_submit})
            if result.get('success') is not True or result.get('error') or result.get('catalog_partial') is True or (result.get('metadata_attempts') or 0) > 1:
                print('FR_STORE_CAPTURE='+json.dumps({'store_uuid':sid,'name':discovered[sid].get('name',''),'store_url':discovered[sid].get('store_url',''),'error':result.get('error'),'metadata_attempts':result.get('metadata_attempts'),'catalog_partial':result.get('catalog_partial',False),'catalog_partial_reasons':result.get('catalog_partial_reasons',[]),'success':result.get('success') is True},ensure_ascii=False),flush=True)
            # A planned worker recycle must not turn interrupted catalog data
            # into a completed store or consume its retry budget.
            if policy is not None and global_limiter.access_stopped() is True and (
                    result.get("success") is not True or result.get("catalog_partial") is True):
                raise RuntimeError("worker interrupted before complete store")
            # HTTP retry budget is exhausted inside fetch_store_raw. Preserve
            # the actual failure and HTTP bodies rather than re-crawling it.
            if result.get("success") is not True:
                if global_limiter.access_stopped() is True:raise RuntimeError("worker access stopped")
                result["success"]=False
                result.setdefault("error","Incomplete store")
            if result.get("catalog_deferred") or result.get("catalog_deferred_children"):raise ValueError("Deferred store")
            checks=body_checksums(raw);result["crawl_elapsed_ms"]=max(1,round((time.monotonic()-start)*1000));result["crawl_api_requests"]=len(checks)
            doc={"run_id":state["run_id"],"source_sha":state["source_sha"],"epoch":state["epoch"],"store_uuid":sid,"token":lease["token"],"worker":index,"store":result,"responses":checks}
            validate_task_document(doc,state,sid,lease,checks)
            (folder/"task.json").write_text(json.dumps(doc,ensure_ascii=False))
            lease["crawl_success"]=result.get("success") is True
            return folder
        except Exception as exc:
            # Keep unsuccessful HTTP evidence for audit, not as a completed store.
            failed_dir=root/"failed-evidence"
            failed_dir.mkdir(exist_ok=True)
            (folder/"error.json").write_text(json.dumps({"store_uuid":sid,"lease":lease["token"],"reason":str(exc)[:1000]},ensure_ascii=False))
            folder.rename(failed_dir/folder.name)
            raise
    uploaded={}
    def publish(seq,rows):
        nonlocal last,previous_api,previous_queue
        if seq in uploaded:
            name,target,records,artifact_id=uploaded[seq]
            queue.finalize_batch(owner,records,{},artifact_id,name)
            for _,folder in rows:shutil.rmtree(folder)
            shutil.rmtree(target);del uploaded[seq]
            return len(records)
        # Artifact names are unique across all GitHub attempts/recovery waves.
        serial=attempt*1000000000+artifact_wave*100000+seq if os.getenv('FR_RUNNER_POOL_REPLACEMENT')=='1' else attempt*1000000+wave*10000+seq
        name=f"fr-worker-{state['epoch']}-{index}-w{serial:02d}"
        target=root/("batch-"+str(serial));tasks=target/"tasks";tasks.mkdir(parents=True)
        records={lease["sid"]:lease["token"] for lease,_ in rows}
        compression_start=time.monotonic()
        with FramedRawWriter(target/"worker.frames.zst") as writer:
            def compress(item):
                lease,folder=item;sid=lease["sid"]
                doc=json.loads((folder/"task.json").read_text());checks=doc["responses"]
                begin=time.monotonic()
                writer.add_store_group(sid,((n,(folder/"raw"/n).read_bytes(),checks[n]) for n in sorted(checks,key=lambda n:(n!=doc["store"].get("response_path"),n))))
                doc["store"]["raw_compression_seconds"]=round(time.monotonic()-begin,3)
                d=tasks/artifact_name(state,sid,lease);d.mkdir()
                (d/"task.json").write_text(json.dumps(doc,ensure_ascii=False))
                return doc["store"]["raw_compression_seconds"]
            # One writer/index; each thread reuses its compressor.
            # No intermediate compressed files or intermediate decompression.
            with ThreadPoolExecutor(max_workers=min(4,os.cpu_count() or 1)) as executor:
                compression_seconds=sum(executor.map(compress,rows))
            idx=writer.finalize()["index"]
        totals["compression_cpu_wall_sum_seconds"]+=compression_seconds
        compression_wall=time.monotonic()-compression_start
        (target/"worker.index.json").write_text(json.dumps({"format":"fr-worker-frames-v1","stores":idx["stores"]}))
        identity={k:state[k] for k in ("run_id","source_sha","epoch")}
        (target/"batch.json").write_text(json.dumps({**identity,"worker":index,"wave":serial,"owner":owner,"name":name,"records":records,"sections":{}}))
        now=time.monotonic()
        snapshot=global_limiter.snapshot();metrics=queue.metrics()
        api={k:max(0,snapshot.get(k,0)-previous_api.get(k,0)) for k in ("requests","successes","rate_limit_events")}
        sb={k:round(max(0,metrics.get(k,0)-previous_queue.get(k,0)),3) for k in ("rpc_calls","http_429","retry_seconds","http_seconds")}
        (target/"summary.json").write_text(json.dumps({**identity,"shard_index":index,"wave":serial,"public_ip":ip,"thread_limit":MAX_WORKER_THREADS,"completed":len(records),"sections_completed":0,"artifact_uploads":1,"api":api,"sb_queue":sb,"timing":{"worker_seconds":now-last,"compression_cpu_wall_sum_seconds":round(compression_seconds,3),"compression_drain_seconds":round(compression_wall,3),"claim_seconds":round(totals["claim_seconds"],3)}}))
        previous_api=snapshot;previous_queue=metrics
        last=now
        upload_start=time.monotonic()
        try:
            result=artifact("upload",name,target)
        finally:
            upload_seconds=round(time.monotonic()-upload_start,3)
            totals["artifact_upload_seconds"]+=upload_seconds
        totals["artifact_uploads"]+=1
        if not result or not result.get("id"):raise RuntimeError("Artifact upload not durable")
        uploaded[seq]=(name,target,records,result["id"])
        queue.finalize_batch(owner,records,{},result["id"],name)
        del uploaded[seq]
        for _,folder in rows:shutil.rmtree(folder)
        shutil.rmtree(target)
        from human_report import diagnostic
        diagnostic("LIVE_CRAWL_CHECKPOINT="+json.dumps({"worker":index,"batch":serial,"stores":len(records),"artifact_id":result["id"],"upload_seconds":upload_seconds}))
        return len(records)
    began=time.monotonic()
    try:
        report=execute(expected=len(ids),threads=MAX_WORKER_THREADS,claim=claim,pulse=lambda:queue.pulse(index,owner),process=process,publish=publish,
            retry=lambda lease,error:queue.release_store(index,owner,lease["sid"],lease["token"]) if global_limiter.access_stopped() is True and os.getenv("FR_QUEUE_BACKEND")=="runner" else queue.retry_store(index,owner,lease["sid"],lease["token"],error),
            stop_claim=lambda:global_limiter.snapshot()["cooldown_remaining_seconds"]>0,
            cooldown_remaining=lambda:global_limiter.cooldown_remaining(),allow_store_failures=True,assist_idle=True,rpc_grace_seconds=240.,single_artifact=True,
            retire_worker=lambda:global_limiter.access_stopped() is True or bool(getattr(getattr(queue,'_rpc_client',None),'wave_draining',False)),
            progress_pulse=(lambda leases:queue.pulse(index,owner,local_done={l['sid']:l['token'] for l in leases},outcomes={l['sid']:l.get('crawl_success') for l in leases}))
            if os.getenv('FR_QUEUE_BACKEND')=='runner' else None)
        if policy is not None and policy.should_recycle():
            # execute() has drained all tasks, released interrupted leases and
            # durably confirmed the final artifact. Persist the last cooldown
            # (including late responses) before requesting a fresh process.
            from human_report import diagnostic
            try:
                policy.publish(policy.state())
            except Exception:
                # Fail closed: if the coordinator cannot acknowledge the rate
                # state, do not let the successor start before the old deadline.
                while global_limiter.cooldown_remaining()>0:
                    time.sleep(min(5.,global_limiter.cooldown_remaining()))
                raise
            queue._rpc_client.complete_worker()
            diagnostic("WORKER_RATE_RECYCLE","已保存成果及降速冷卻狀態；結束本工作機，由替補機接續，冷卻期限不重置。")
            raise RuntimeError("Planned worker recycle after rate reduction; cooldown retained")
        if global_limiter.access_stopped() is True:
            from human_report import diagnostic
            if policy is not None:
                if policy.publish is not None:
                    policy.publish(policy.state())
            diagnostic("WORKER_ACCESS_STOPPED","上游拒絕存取；已停止此機 API 請求，保留已完成成果並釋出未完成任務。")
        if os.getenv('FR_RUNNER_POOL_REPLACEMENT')=='1':queue._rpc_client.complete_worker()
        return report
    finally:
        transport.close()
        # Metrics are diagnostic, never a new release gate. Preserve full
        # worker totals, including the final upload and zero-result workers.
        final={"run_id":state["run_id"],"source_sha":state["source_sha"],"epoch":state["epoch"],
               "shard_index":index,"attempt":attempt,"wave":artifact_wave,"public_ip":ip,
               "api":global_limiter.snapshot(),"sb_queue":queue.metrics(),
               "artifact_uploads":totals["artifact_uploads"],
               "timing":{"worker_seconds":round(time.monotonic()-began,3),
                         "claim_seconds":round(totals["claim_seconds"],3),
                         "compression_cpu_wall_sum_seconds":round(totals["compression_cpu_wall_sum_seconds"],3),
                         "artifact_upload_seconds":round(totals["artifact_upload_seconds"],3)}}
        if "idle_seconds" in report:
            final["timing"]["idle_queue_seconds"]=report["idle_seconds"]
            final["timing"]["cooldown_idle_seconds"]=report.get("cooldown_idle_seconds",0)
        from human_report import diagnostic,summary
        report_text=f"【爬蟲工作機 {index} 結束報告】耗時 {final['timing']['worker_seconds']/60:.1f} 分鐘｜上傳 {totals['artifact_uploads']} 次｜上傳耗時 {totals['artifact_upload_seconds']:.1f} 秒｜API 請求 {final['api'].get('requests',0):,} 次｜限流 {final['api'].get('rate_limit_events',0):,} 次"
        diagnostic("LIVE_CRAWL_WORKER_END="+json.dumps(final),report_text)
        summary(report_text)
        # Upload duration is logged, not stored in a second Artifact.
