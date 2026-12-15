import os,sys,tempfile,unittest,uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from runner_pool.storage import Pool
from runner_pool.replacement import Registry,physical_id
from runner_pool.service import replacement_jobs
from unittest.mock import patch
class ProductionReplacementTests(unittest.TestCase):
    def test_replacement_preserves_store_retry_budget_and_fences(self):
        for phase in ("crawl","db"):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as tmp:
                p=Pool(Path(tmp)/"pool.sqlite","123",1,phase)
                try:
                    seed={"rows":[{"sid":"a"}],"epoch":"e","source_sha":"s"} if phase=="crawl" else {"rows":[{"store_uuid":"a","source":{}}]}
                    p.dispatch(0,"seed","seed",seed);r=Registry(p)
                    def admit(gen):
                        peer=physical_id(1,gen)
                        proofs=[r.dispatch(peer,uuid.uuid4().hex,"slot_probe",{"nonce":uuid.uuid4().hex})["proof"] for _ in range(3)]
                        r.dispatch(peer,uuid.uuid4().hex,"slot_confirm",{"proofs":proofs,"rtt_ms":1})
                        return peer
                    old=None
                    for gen in range(1,12):
                        peer=admit(gen);row=r.dispatch(peer,uuid.uuid4().hex,"claim",{"worker":1})["claimed"]
                        self.assertEqual(row["retry_count"],1)
                        if old:
                            with self.assertRaises(ValueError):r.dispatch(old,uuid.uuid4().hex,"claim",{"worker":1})
                        r.retire(1,gen,"job failed");old=peer
                    self.assertEqual(p.status(),{"pending":1})
                    peer=admit(12);row=r.dispatch(peer,uuid.uuid4().hex,"claim",{"worker":1})["claimed"]
                    self.assertEqual(row["retry_count"],1)
                    r.dispatch(peer,uuid.uuid4().hex,"finish",{"worker":1,"store_uuid":"a","token":row["lease_token"],"result":{"artifact":"committed"}})
                    self.assertTrue(r.terminal())
                    self.assertEqual(r.dispatch(physical_id(2,1),uuid.uuid4().hex,"slot_probe",{"nonce":uuid.uuid4().hex}),{"terminal":True})
                finally:p.db.close()
    def test_drain_fences_new_claims_but_allows_completion(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Pool(Path(tmp)/"pool.sqlite","123",1,"crawl")
            try:
                p.dispatch(0,"seed","seed",{"rows":[{"sid":"a"},{"sid":"b"}],"epoch":"e","source_sha":"s"})
                r=Registry(p);peer=physical_id(1,1)
                proofs=[r.dispatch(peer,uuid.uuid4().hex,"slot_probe",{"nonce":uuid.uuid4().hex})["proof"] for _ in range(3)]
                r.dispatch(peer,"confirm","slot_confirm",{"proofs":proofs,"rtt_ms":1})
                row=r.dispatch(peer,"claim","claim",{"worker":1})["claimed"]
                r.begin_drain()
                self.assertTrue(r.dispatch(peer,"pulse","control",{"worker":1,"action":"pulse"})["wave_draining"])
                self.assertIsNone(r.dispatch(peer,"another","claim",{"worker":1})["claimed"])
                self.assertEqual(r.dispatch(peer,"exchange","exchange",{"worker":1,"slots":8})["claimed"],[])
                self.assertEqual(r.dispatch(physical_id(2,1),"probe","slot_probe",{}),{"wave_draining":True})
                self.assertEqual(r.dispatch(physical_id(2,1),"confirm","slot_confirm",{}),{"wave_draining":True})
                r.dispatch(peer,"done","finish",{"worker":1,"store_uuid":row["task_key"],"token":row["lease_token"],"result":{"artifact":"committed"}})
                r.dispatch(peer,"worker-done","slot_done",{})
                self.assertEqual(p.status(),{"completed":1,"pending":1})
            finally:p.db.close()

    def test_drain_marker_never_means_pool_empty(self):
        from runner_pool.replacement import pool_empty, pool_draining
        from unittest.mock import patch
        with patch("runner_pool.replacement.artifact", side_effect=lambda op,name,path: name.endswith("-drain")):
            self.assertFalse(pool_empty("prefix"))
            self.assertTrue(pool_draining("prefix"))
        with patch("runner_pool.replacement.artifact", side_effect=lambda op,name,path: name.endswith("-empty")):
            self.assertTrue(pool_empty("prefix"))
            self.assertFalse(pool_draining("prefix"))

    def test_startup_handoff_counts_distinct_failed_slots_before_admission(self):
        from runner_pool.service import startup_failed_slots
        rows={(1,1):("completed","failure"),(1,2):("completed","failure"),
              (2,1):("completed","timed_out"),(3,1):("completed","failure"),
              (4,1):("in_progress",""),(5,1):("completed","success")}
        self.assertEqual(startup_failed_slots(rows,{"active":{},"history":[]}),{1,2,3})
        self.assertEqual(startup_failed_slots(rows,{"active":{4:4},"history":[]}),set())
        self.assertEqual(startup_failed_slots(rows,{"active":{},"history":[{"slot":4}]}),set())

    def test_shared_startup_handoff_requires_all_first_slots_and_zero_admissions(self):
        from runner_pool.service import startup_handoff_slots
        empty={"active":{},"history":[]}
        all_failed={(slot,1):("completed","failure") for slot in range(1,16)}
        self.assertEqual(startup_handoff_slots(all_failed,empty,15),set(range(1,16)))
        fourteen={key:val for key,val in all_failed.items() if key!=(15,1)}
        fourteen[(15,2)]=("completed","failure")
        self.assertEqual(startup_handoff_slots(fourteen,empty,15),set())
        self.assertEqual(startup_handoff_slots(all_failed,{"history":[{"slot":1}],"active":{}},15),set())
        self.assertEqual(startup_handoff_slots(all_failed,{"history":[],"active":{1:1}},15),set())
        self.assertEqual(startup_handoff_slots({**all_failed,(15,1):("in_progress","")},empty,15),set())
        self.assertEqual(startup_handoff_slots({(slot,1):("completed","failure") for slot in range(1,4)},empty,15),set())
        self.assertEqual(startup_handoff_slots({**all_failed,(15,1):("completed","timed_out")},empty,15),set(range(1,16)))
        self.assertEqual(startup_handoff_slots({**all_failed,(15,1):("completed","success")},empty,15),set())

    def test_shared_all_first_slots_failed_saves_and_drains(self):
        from runner_pool.service import run_replacement
        from unittest.mock import Mock
        import threading
        for project in ("FoodRadar","FoodRadar-TW"):
            for phase in ("crawl","db"):
                with self.subTest(project=project,phase=phase):
                    pool=Mock()
                    pool.status.return_value={"pending":53732}
                    pool.report_snapshot.return_value=({"pending":53732},{"success":0,"failed_capture":0,"unknown":0})
                    coordinator=Mock()
                    coordinator.registry.snapshot.return_value={"active":{},"history":[],"finished":[]}
                    coordinator.registry.lock=threading.RLock()
                    coordinator.registry.terminal.return_value=False
                    rows={(slot,1):("completed","failure") for slot in range(1,16)}
                    env={"GITHUB_REPOSITORY":"fafagoback/"+project,"GITHUB_RUN_ATTEMPT":"1",
                         "FR_CRAWL_WAVE":"0","FR_DB_WAVE":"0","FR_RUNNER_POOL_GENERATIONS":"16",
                         "FR_RUNNER_POOL_JOB_PREFIX":"worker "}
                    with patch.dict(os.environ,env), \
                         patch("runner_pool.replacement.Coordinator",return_value=coordinator), \
                         patch("runner_pool.replacement.mark_wave_stop") as mark, \
                         patch("runner_pool.service.replacement_jobs",return_value=rows), \
                         patch("runner_pool.service.time.monotonic",return_value=100), \
                         patch("runner_pool.service.save") as save, \
                         patch("runner_pool.service.diagnostic"):
                        run_replacement(phase,pool,"prefix","123",1,15,21000)
                    coordinator.registry.begin_drain.assert_called_once()
                    mark.assert_called_once_with("prefix","drain")
                    save.assert_called_once_with(pool,"prefix","checkpoint-000001")
                    coordinator.close.assert_called_once()

    def test_job_status_ignores_other_stage(self):
        from types import SimpleNamespace
        stdout="爬蟲工作機 1 / 第 1 台\tcompleted\tfailure\n爬蟲工作機 1 / 第 2 台\tin_progress\t\nDB 工作機 1 / 第 1 台\tcompleted\tsuccess\n"
        with patch.dict(os.environ,{"GH_TOKEN":"x","GITHUB_REPOSITORY":"x/y","GITHUB_RUN_ID":"123"}),patch("runner_pool.service.subprocess.run",return_value=SimpleNamespace(returncode=0,stdout=stdout)):
            self.assertEqual(replacement_jobs("爬蟲工作機 "),{(1,1):("completed","failure"),(1,2):("in_progress","")})

    def test_recovery_accepts_replacement_job_name_and_original_attempt(self):
        from stream_ingest import recovery_evidence
        from types import SimpleNamespace
        run={"status":"completed","conclusion":"failure","head_branch":"main","path":".github/workflows/crawl.yml","head_sha":"abc"}
        jobs=[{"name":"全台店家去重","conclusion":"success","run_attempt":2,"started_at":"2026-12-07T00:00:00Z","completed_at":"2026-12-07T00:01:00Z"},{"name":"爬蟲工作機 1 / 第 2 台","conclusion":"success","completed_at":"2026-12-07T00:02:00Z"}]
        gh=SimpleNamespace(get=lambda _:run,pages=lambda *_:jobs)
        self.assertEqual(recovery_evidence(gh,"123")[:3],("abc",2,"20261207080200"))

    def test_verified_artifact_recovery_does_not_replace_committed_result(self):
        from runner_pool.recover_artifacts import digest
        self.assertEqual(len(digest(b"receipt")),64)
        with tempfile.TemporaryDirectory() as tmp:
            p=Pool(Path(tmp)/"pool.sqlite","123",1,"crawl")
            try:
                p.dispatch(0,"seed","seed",{"rows":[{"sid":"a"},{"sid":"b"}],"epoch":"e","source_sha":"s"})
                row={"sid":"a","worker":1,"owner":"worker","token":"a"*32,"result":{"artifact_id":123,"batch_name":"verified"}}
                self.assertEqual(p.recover_verified([row]),1)
                self.assertEqual(p.recover_verified([{**row,"result":{"artifact_id":456,"batch_name":"stale"}}]),0)
                self.assertEqual(p.status(),{"completed":1,"pending":1})
            finally:p.db.close()

    def test_same_run_recovery_preserves_committed_and_retry_budget(self):
        from runner_pool.recovery_plan import prepare
        with tempfile.TemporaryDirectory() as tmp:
            p=Pool(Path(tmp)/"pool.sqlite","123",1,"crawl")
            try:
                p.dispatch(0,"seed","seed",{"rows":[{"sid":"a"},{"sid":"b"}],"epoch":"e","source_sha":"s"})
                first=p.dispatch(1,"a","claim",{"worker":1})["claimed"]
                second=p.dispatch(2,"b","claim",{"worker":2})["claimed"]
                self.assertEqual(first["retry_count"],1)
                def recover(pool):
                    return pool.recover_verified([{"sid":first["task_key"],"worker":1,"owner":"test","token":first["lease_token"],"result":{"artifact_id":1,"batch_name":"test"}}])
                result=prepare(p,recover=recover)
                self.assertEqual(result["status"],{"completed":1,"pending":1})
                self.assertTrue(result["active"])
                retry=p.dispatch(2,"again","claim",{"worker":2})["claimed"]
                self.assertEqual(retry["task_key"],second["task_key"])
                self.assertEqual(retry["retry_count"],1)
            finally:p.db.close()

    def test_explicit_resume_identity(self):
        from pool_identity import identity
        with patch.dict(os.environ,{"GITHUB_RUN_ID":"456","GITHUB_RUN_ATTEMPT":"1","FR_POOL_RESUME_RUN":"123"}):
            self.assertEqual(identity({"pool_run_id":"123","pool_attempt":2}),("123",2))
            with self.assertRaises(ValueError):
                identity({"pool_run_id":"122","pool_attempt":1})

class PoolReportingPolicyTests(unittest.TestCase):
    def test_report_interval_and_exit_report(self):
        from runner_pool.service import PoolReporter
        from unittest.mock import Mock,patch
        pool=Mock()
        pool.report_snapshot.return_value=({"pending":1},{"success":0,"failed_capture":0,"unknown":0})
        r=PoolReporter("crawl",pool,1,15,100)
        self.assertFalse(r.due(699))
        self.assertTrue(r.due(700))
        with patch("runner_pool.service.diagnostic") as log,patch("runner_pool.service.summary") as summary:
            r.emit(15,now=700)
            self.assertFalse(r.due(1299))
            self.assertTrue(r.due(1300))
            r.finish(0,False)
            self.assertIn("異常結束",log.call_args.args[1])
            self.assertIsNone(log.call_args.kwargs["group"])
            self.assertEqual(log.call_args_list[0].kwargs["group"],"【爬蟲工作池報告】已執行 00:10:00")
            summary.assert_called_once()

    def test_actions_report_group_in_both_repositories(self):
        from human_report import diagnostic
        from contextlib import redirect_stdout
        from io import StringIO
        for repository in ("fafagoback/FoodRadar","fafagoback/FoodRadar-TW"):
            out=StringIO()
            with patch.dict(os.environ,{"GITHUB_REPOSITORY":repository}),redirect_stdout(out):
                diagnostic("machine record","full report",group="periodic")
                diagnostic("terminal record","final report")
            self.assertEqual(out.getvalue().splitlines()[:4],
                             ["::group::periodic","full report","machine record","::endgroup::"])
            self.assertEqual(out.getvalue().splitlines()[4],"final report")

    def test_live_loop_has_no_periodic_checkpoint_and_reports_at_deadline(self):
        from runner_pool.service import run_replacement
        from unittest.mock import Mock,patch
        pool=Mock()
        pool.status.return_value={"pending":1}
        pool.report_snapshot.return_value=({"pending":1},{"success":0,"failed_capture":0,"unknown":0})
        coordinator=Mock()
        coordinator.registry.snapshot.return_value={"active":{},"finished":[]}
        coordinator.registry.terminal.return_value=False
        with patch.dict(os.environ,{"FR_RUNNER_POOL_GENERATIONS":"1","FR_RUNNER_POOL_JOB_PREFIX":"worker","GITHUB_RUN_ATTEMPT":"1","FR_CRAWL_WAVE":"0"}), \
             patch("runner_pool.replacement.Coordinator",return_value=coordinator), \
             patch("runner_pool.service.time.monotonic",side_effect=[0,0,120,300,600,601,602]), \
             patch("runner_pool.service.time.sleep"),patch("runner_pool.service.replacement_jobs",return_value={}), \
             patch("runner_pool.service.save") as save,patch("runner_pool.service.diagnostic") as log:
            with self.assertRaises(TimeoutError):
                run_replacement("crawl",pool,"prefix","123",1,1,601)
        save.assert_called_once_with(pool,"prefix","checkpoint-000001")
        reports=[x.args[1] for x in log.call_args_list if x.args[0].startswith("RUNNER_POOL_REPLACEMENT_STATUS=")]
        self.assertEqual(len(reports),2)
        self.assertIn("00:10:00",reports[0])
        self.assertIn("異常結束",reports[1])

    def test_completed_pool_at_deadline_is_success(self):
        from runner_pool.service import run_replacement
        from unittest.mock import Mock,patch
        pool=Mock()
        pool.status.return_value={"completed":1}
        pool.report_snapshot.return_value=({"completed":1},{"success":1,"failed_capture":0,"unknown":0})
        coordinator=Mock()
        coordinator.registry.snapshot.return_value={"active":{},"finished":[]}
        with patch.dict(os.environ,{"FR_RUNNER_POOL_GENERATIONS":"1","FR_RUNNER_POOL_JOB_PREFIX":"worker","GITHUB_RUN_ATTEMPT":"1","FR_CRAWL_WAVE":"0"}), \
             patch("runner_pool.replacement.Coordinator",return_value=coordinator), \
             patch("runner_pool.replacement.mark_empty"), \
             patch("runner_pool.service.time.monotonic",side_effect=[0,601,601,602]), \
             patch("runner_pool.service.replacement_jobs",return_value={}), \
             patch("runner_pool.service.save") as save,patch("runner_pool.service.diagnostic") as log:
            run_replacement("crawl",pool,"prefix","123",1,1,601)
        save.assert_called_once_with(pool,"prefix","final")
        self.assertIn("正常結束",log.call_args.args[1])

    def test_recovery_accepts_and_checks_optional_serving_sidecar(self):
        import io,json,zipfile,zstandard as zstd
        from datetime import datetime,timezone
        from runner_pool.recover_artifacts import db_rows,digest
        sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src/fr_db"))
        from price_retention import retention_cutoff
        from unittest.mock import Mock,patch
        from types import SimpleNamespace
        sid="a";token="a"*32
        plan={"weights":{sid:1},"selected_batches":[],"retention_at":"2026-12-08T00:00:00+00:00"}
        cutoff=retention_cutoff(datetime.fromisoformat(plan["retention_at"]))
        state=json.dumps({"store_uuid":sid,"shop":[{"store_uuid":sid},[],[]]}).encode()
        frame=zstd.ZstdCompressor().compress(state);side=b"serving frame"
        rec={"store_uuid":sid,"retention":{"cutoff":cutoff},"counts":{},"frame":[0,len(frame),digest(state),digest(frame)],"serving":[0,len(side),digest(side)]}
        line=(json.dumps(rec)+"\n").encode()
        name="frt-db-output-123-01-r123-a1-w0-g1-b1"
        meta={"artifact":name,"source_run_id":"123","worker":1,"stores":[{"store_uuid":sid,"token":token,"sha256":digest(line)}]}
        def check(payload):
            out=io.BytesIO()
            with zipfile.ZipFile(out,"w") as z:
                z.writestr("finalize.json",json.dumps(meta));z.writestr("stores.jsonl.zst",zstd.ZstdCompressor().compress(line))
                z.writestr("state.frames.zst",frame);z.writestr("serving.frames.zst",payload)
            with zipfile.ZipFile(out) as z,patch.dict(os.environ,{"GITHUB_RUN_ID":"123"}):
                return db_rows(z,set(z.namelist()),SimpleNamespace(run="123"),{"name":name},{sid},plan)
        self.assertEqual(check(side)[0]["sid"],sid)
        with self.assertRaises(ValueError):check(b"x"*len(side))
