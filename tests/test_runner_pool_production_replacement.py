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
