import hashlib, json, os, shutil, sys, tempfile, threading, unittest, uuid, zipfile
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db"),str(ROOT/"src/fr_db/tests"),str(ROOT/"tests")]
import live_crawl_worker as crawl
import live_db_worker as db
from dynamic_crawl import artifact as actual_artifact
from raw_archive import FramedRawWriter,FramedRawReader
from stream_ingest import read_worker, prefer_final_metrics
from db_16 import merge_artifacts
from test_db_store_result import SID,observation
from db_store_result import compute_store
from datetime import datetime,timezone
BATCH="20261125133219"
class FixturePool:
    def __init__(self,ids,run,sha,epoch):
        self.ids=ids;self.run=run;self.sha=sha;self.epoch=epoch;self.pending=list(ids);self.running={};self.done={};self.lock=threading.RLock()
    def read(self):
        return {"run_id":self.run,"source_sha":self.sha,"epoch":self.epoch,"tasks":self.ids}
    def verify_roster(self,source_sha,epoch,ids):
        assert (source_sha,epoch,ids)==(self.sha,self.epoch,self.ids)
        return {"run_id":self.run,"source_sha":self.sha,"epoch":self.epoch}
    def status(self,*args):
        with self.lock:return {"pending":len(self.pending),"running":len(self.running),"completed":len(self.done)}
    pulse=status
    def metrics(self):return {}
    def take(self,worker,owner):
        with self.lock:
            if not self.pending:return None
            sid=self.pending.pop(0);lease={"worker":worker,"owner":owner,"token":uuid.uuid4().hex,"sid":sid};self.running[sid]=lease
            return lease
    def exchange(self,owner,index,n,*args):
        rows=[]
        for _ in range(n):
            row=self.take(index,owner)
            if row:rows.append(("store",row["sid"],None,row))
        return rows,False
    def claim(self,index,*args):
        row=self.take(index,"db")
        return {"claimed":({"store_uuid":row["sid"],"lease_token":row["token"],"source":{"source_run_id":self.run}} if row else None)}
    def retry_store(self,*args):raise AssertionError("unexpected fixture failure "+repr(args))
    def finalize_batch(self,*args):
        with self.lock:
            if len(args)==5:
                owner,records,sections,aid,name=args
                for sid,token in records.items():
                    row=self.running.pop(sid);assert row["token"]==token and row["owner"]==owner
                    self.done[sid]={**row,"artifact_id":aid,"batch_name":name}
            else:
                index,name,records=args
                for row in records:
                    sid=row["store_uuid"];lease=self.running.pop(sid);assert lease["token"]==row["token"]
                    self.done[sid]={"status":"completed","store_uuid":sid,"result":{"artifact":name,"sha256":row["sha256"]}}
class LiveArtifactTest(unittest.TestCase):
    def test_final_metrics_include_tail_and_bad_sidecars_do_not_block(self):
        checkpoint={"artifact_uploads":1,"api":{"requests":10,"successes":8,"rate_limit_events":1}}
        final={"attempt":1,"wave":0,"artifact_uploads":2,
               "api":{"requests":15,"successes":12,"rate_limit_events":2},
               "sb_queue":{"rpc_calls":7,"http_429":0,"retry_seconds":0.0,"http_seconds":0.5},
               "timing":{"worker_seconds":10.0,"claim_seconds":1.0,"compression_cpu_wall_sum_seconds":2.0,"artifact_upload_seconds":3.0}}
        result=prefer_final_metrics(checkpoint,[final])
        self.assertTrue(result["final_metrics_available"])
        self.assertEqual(result["api"]["requests"],15)
        self.assertEqual(result["timing"]["artifact_upload_seconds"],3)
        for malformed in (dict(final,artifact_uploads="two"),dict(final,api={"requests":float("nan")}),dict(final,api=None),dict(final,artifact_uploads=0)):
            result=prefer_final_metrics(checkpoint,[malformed])
            self.assertFalse(result["final_metrics_available"])
            self.assertEqual(result["api"],checkpoint["api"])
        self.assertFalse(prefer_final_metrics(checkpoint,[final,final])["final_metrics_available"])


    def test_failed_http_capture_is_persisted_once_without_requeue(self):
        run="100";sha="a"*40;epoch="abcdef0123456789"
        with tempfile.TemporaryDirectory() as tmp,patch.dict(os.environ,{"GITHUB_RUN_ID":run,"GITHUB_SHA":sha,"GITHUB_RUN_ATTEMPT":"1","FR_CRAWL_WAVE":"0"}):
            root=Path(tmp);pool=FixturePool([SID],run,sha,epoch);saved=root/"saved";saved.mkdir()
            def store_artifact(op,name,target):
                shutil.copytree(target,saved/name);return {"id":1}
            def fetch(item,raw,**kw):
                return {"store_uuid":SID,"store_url":"https://www.ubereats.com/tw/store/a/"+SID,"success":False,"error":"HTTP 403"}
            with patch.object(crawl,"ROOT",root),patch.object(crawl,"shared_identity",return_value=({"stores":[{"store_uuid":SID}],"source_sha":sha},epoch,[SID])),patch.object(crawl,"runtime_queue",return_value=pool),patch.object(crawl,"public_ip",return_value="fixture"),patch.object(crawl,"fetch_store_raw",side_effect=fetch) as call,patch.object(crawl,"artifact",side_effect=store_artifact),patch.object(crawl,"global_limiter") as limiter:
                limiter.snapshot.return_value={"cooldown_remaining_seconds":0}
                crawl.run({},0,root/"roster.json")
            self.assertEqual(call.call_count,1)
            task=next(saved.rglob("task.json"))
            self.assertFalse(json.loads(task.read_text())["store"]["success"])
    def test_rate_recycle_commits_complete_and_releases_interrupted_store(self):
        from menu_core import AdaptiveRateLimiter
        from types import SimpleNamespace
        run="100";sha="a"*40;epoch="abcdef0123456789"
        other="eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
        self.assertNotEqual(SID,other)
        ids=[SID,other]
        env={"GITHUB_RUN_ID":run,"GITHUB_SHA":sha,"GITHUB_RUN_ATTEMPT":"1",
             "FR_CRAWL_WAVE":"0","FR_RUNNER_POOL_GENERATION":"1",
             "FR_QUEUE_BACKEND":"runner","FR_RUNNER_POOL_REPLACEMENT":"1"}
        with tempfile.TemporaryDirectory() as tmp,patch.dict(os.environ,env):
            root=Path(tmp);saved=root/"saved";saved.mkdir()
            pool=FixturePool(ids,run,sha,epoch)
            states=[];done=[]
            def post(op,args):
                self.assertEqual(op,"crawl_rate_state")
                if args:states.append(dict(args["state"]))
                return {}
            def complete_worker():
                self.assertEqual(set(pool.done),{SID})
                self.assertEqual(pool.pending,[other])
                self.assertFalse(pool.running)
                self.assertGreater(states[-1]["remaining_seconds"],100)
                done.append(True)
            pool._rpc_client=SimpleNamespace(replacement=True,post=post,complete_worker=complete_worker,wave_draining=False)
            pool.pulse=lambda *args,**kwargs:pool.status()
            def release(index,owner,sid,token):
                with pool.lock:
                    lease=pool.running.pop(sid)
                    self.assertEqual(lease["token"],token)
                    pool.pending.append(sid)
            pool.release_store=release
            limiter=AdaptiveRateLimiter()
            fetched=threading.Event()
            def fetch(item,raw,**kw):
                sid=item["store_uuid"]
                if sid==SID:
                    path=raw/"stores/a.body";path.parent.mkdir(parents=True);path.write_bytes(b'{"data":{"title":"fixture"}}')
                    fetched.set()
                    return {"store_uuid":sid,"store_url":"https://www.ubereats.com/tw/store/a/"+sid,"success":True,"response_path":"stores/a.body","catalog_complete":True,"catalog_section_count":0,"catalog_sections_finished":0,"catalog_responses":[]}
                self.assertTrue(fetched.wait(2))
                limiter.trigger_backoff(15,retry_after=180)
                return {"store_uuid":sid,"success":False,"error":"HTTP 429"}
            def store_artifact(op,name,target):
                shutil.copytree(target,saved/name);return {"id":1}
            cfg={"project":"frt","crawl_rate":{"initial_req_s":11,"fallback_req_s":8,"cooldown_seconds":75,
                    "start_at_legacy":True,"restart_on_rate_drop":True}}
            shared={"stores":[{"store_uuid":sid} for sid in ids],"source_sha":sha}
            with patch.object(crawl,"ROOT",root),patch.object(crawl,"shared_identity",return_value=(shared,epoch,ids)),patch.object(crawl,"runtime_queue",return_value=pool),patch.object(crawl,"public_ip",return_value="fixture"),patch.object(crawl,"fetch_store_raw",side_effect=fetch),patch.object(crawl,"artifact",side_effect=store_artifact),patch.object(crawl,"global_limiter",limiter):
                with self.assertRaisesRegex(RuntimeError,"Planned worker recycle"):
                    crawl.run(cfg,0,root/"roster.json")
            self.assertEqual(done,[True])
            self.assertEqual(len(list(saved.rglob("task.json"))),1)
            self.assertEqual(states[-1]["stage"],2)
            self.assertFalse(states[-1]["blocked"])

    def test_crawl_checkpoint_to_local_db_to_merge(self):
        run=os.environ.get("GITHUB_RUN_ID","100")
        sha=os.environ.get("GITHUB_SHA","a"*40);epoch="abcdef0123456789"
        with tempfile.TemporaryDirectory() as tmp,patch.dict(os.environ,{"GITHUB_RUN_ID":run,"GITHUB_SHA":sha,"GITHUB_RUN_ATTEMPT":"1","FR_POOL_RESUME_RUN":"","FR_DB_LOCAL_ONLY":"1"}):
            root=Path(tmp);saved=root/"artifacts";saved.mkdir()
            index=0;ids=[SID];pool=FixturePool(ids,run,sha,epoch);objects={}
            def store_artifact(op,name,target):
                self.assertEqual(op,"upload");target=Path(target)
                dest=saved/name
                if os.environ.get("FR_TEST_REAL_ARTIFACT")=="1":
                    receipt=actual_artifact("upload",name,target)
                    actual_artifact("recover",name,dest)
                    for p in target.rglob("*"):
                        if p.is_file():self.assertEqual(p.read_bytes(),(dest/p.relative_to(target)).read_bytes())
                else:
                    shutil.copytree(target,dest);receipt={"id":len(objects)+1}
                objects[name]=receipt;return receipt
            body=b'{"data":{"title":"fixture"}}'
            def fetch(item,raw,**kw):
                path=raw/"stores/a.body";path.parent.mkdir(parents=True);path.write_bytes(body)
                return {"store_uuid":SID,"store_url":"https://www.ubereats.com/tw/store/a/"+SID,"success":True,"response_path":"stores/a.body","catalog_complete":True,"catalog_section_count":0,"catalog_sections_finished":0,"catalog_responses":[]}
            with patch.object(crawl,"ROOT",root),patch.object(crawl,"shared_identity",return_value=({"stores":[{"store_uuid":SID}],"source_sha":sha},epoch,ids)),patch.object(crawl,"runtime_queue",return_value=pool),patch.object(crawl,"public_ip",return_value="fixture"),patch.object(crawl,"fetch_store_raw",side_effect=fetch),patch.object(crawl,"artifact",side_effect=store_artifact),patch.object(crawl,"global_limiter") as limiter:
                limiter.snapshot.return_value={"cooldown_remaining_seconds":0}
                report=crawl.run({},0,root/"roster.json")
            self.assertEqual(report["committed"],1)
            self.assertEqual(len(objects),1)
            metrics=json.loads(next(saved.glob("fr-worker-*/summary.json")).read_text())
            self.assertEqual(metrics["artifact_uploads"],1)
            self.assertGreaterEqual(metrics["timing"]["compression_drain_seconds"],0)
            lease=pool.done[SID];name=lease["batch_name"];folder=saved/name
            zp=root/"worker.zip"
            with zipfile.ZipFile(zp,"w") as out:
                for p in folder.rglob("*"):
                    if p.is_file():out.write(p,p.relative_to(folder).as_posix())
            rawroot=root/"inputs";rawroot.mkdir()
            frames=rawroot/"capture.frames.zst";idx=rawroot/"capture.index.json.zst"
            with zipfile.ZipFile(zp) as z,FramedRawWriter(frames,idx) as writer:
                _,stores,checks=read_worker(z,set(z.namelist()),pool.read(),{"name":name,"id":lease["artifact_id"]},{SID:lease},writer,root/"reports")
                proof=writer.finalize(batch_id=BATCH)
            with FramedRawReader(frames,idx) as reader:self.assertEqual(reader.extractfile("stores/a.body").read(),body)
            manifest={"format":"foodradar-immutable-http-body-v2","batch_id":BATCH,"complete":True,"archive_path":"Raw/fixture/frames","frames_sha256":proof["frames_sha256"],"index_path":"Raw/fixture/index","index_sha256":proof["index_sha256"],"responses":checks,"stores":stores}
            mf=rawroot/"manifest.json";mf.write_text(json.dumps(manifest))
            def desc(path,remote):return {"local":path.name,"path":remote,"sha256":hashlib.sha256(path.read_bytes()).hexdigest(),"bytes":path.stat().st_size}
            from dynamic_input import roster_digest
            plan={"repo":"no-hf","source_run_id":run,"pool_run_id":run,"pool_attempt":1,"batch_id":BATCH,"selected_batches":[BATCH],"weights":{SID:100},"stores":1,"previous":None,"retention_at":"2026-12-01T00:00:00+00:00","batch_stores":{BATCH:1},"source_rosters":{BATCH:roster_digest(ids)},"staged":{BATCH:{"format":"foodradar-raw-index-v2","batch_id":BATCH,"frames":desc(frames,manifest["archive_path"]),"index":desc(idx,manifest["index_path"]),"manifest":desc(mf,"Raw/fixture/manifest")}}}
            dbpool=FixturePool(ids,run,sha,epoch)
            # Replace only Uber-specific body decoding, not the real local input, price logic or merge.
            def decode(entry,read):
                self.assertIsNotNone(read)
                self.assertGreater(len(read(0,frames.stat().st_size)),0)
                return observation(100),False
            with patch.object(db,"ROOT",root),patch.object(db,"DBTaskPool",return_value=dbpool),patch.object(db,"artifact",side_effect=store_artifact),patch("dynamic_input.INPUT_ROOT",rawroot),patch("dynamic_input.hf_hub_download",side_effect=AssertionError("HF download forbidden")),patch("db_worker.decode_store_task",side_effect=decode):
                report=db.run(1,plan)
            self.assertEqual(report["committed"],1)
            self.assertEqual(len(objects),2)
            result=merge_artifacts(saved,list(dbpool.done.values()),root/"merge/working.sqlite",plan,flush_every=1)
            self.assertEqual(result["stores"],1)
if __name__=="__main__":unittest.main()
