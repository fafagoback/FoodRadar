"""Three-entry FR Action contract: three independent runs."""
import unittest
from pathlib import Path
import yaml

ROOT=Path(__file__).resolve().parents[1]
def load(name):
    return yaml.load((ROOT/".github/workflows"/name).read_text(encoding="utf-8"),Loader=yaml.BaseLoader)

class PipelineWiringTests(unittest.TestCase):
    def setUp(self):
        self.crawl=load("crawl.yml")
        self.pages=load("pages.yml")
        self.clean=load("fr-retention.yml")
    def test_exactly_three_workflow_files(self):
        names=sorted(p.name for p in (ROOT/".github/workflows").glob("*.yml"))
        self.assertEqual([n for n in names if n != "fr-integration-tests.yml"],["crawl.yml","fr-retention.yml","pages.yml"])
    def test_scheduled_production_crawl_and_removed_lab(self):
        self.assertEqual(set(self.crawl["on"]),{"workflow_dispatch","schedule"})
        self.assertEqual(self.crawl["on"]["schedule"][0]["cron"],"30 10,22 * * *")
        self.assertNotIn("schedule",self.pages["on"])
        self.assertNotIn("db-lab",self.crawl["jobs"])
        self.assertNotIn("db-lab",self.pages["jobs"])
        self.assertEqual(self.crawl["concurrency"]["group"],"foodradar-crawl-pipeline-v3")
        self.assertEqual(self.crawl["on"]["workflow_dispatch"]["inputs"]["mode"]["default"],"crawl")
        source=(ROOT/".github/workflows/crawl.yml").read_text(encoding="utf-8")
        self.assertNotIn("FR_RECOVER_DB_504",source)
        self.assertIn("github.event_name == 'schedule' || (github.event_name == 'workflow_dispatch' && inputs.mode == 'crawl')",source)
        pages_source=(ROOT/".github/workflows/pages.yml").read_text(encoding="utf-8")
        self.assertIn("EXPECTED_BATCH",pages_source)
        clean_source=(ROOT/".github/workflows/fr-retention.yml").read_text(encoding="utf-8")
        self.assertIn("requirements-retention.txt",clean_source)
        self.assertNotIn("-r requirements.txt",clean_source)
    def test_consistent_production_workflow_names(self):
        for workflow, name in (
            (self.crawl, "FoodRadar 01｜資料爬取與更新"),
            (self.pages, "FoodRadar 02｜網站部署"),
            (self.clean, "FoodRadar 03｜儲存空間清理"),
        ):
            self.assertEqual(workflow["name"], name)
            self.assertTrue(workflow["run-name"].startswith(name + "｜#"))
            if workflow is not self.pages:
                self.assertNotIn("push", workflow["on"])
        self.assertEqual(self.pages["on"]["push"]["branches"],["main"])
        self.assertIn("web/**",self.pages["on"]["push"]["paths"])
        self.assertNotIn("PURGE_FR_67_RUNS", (ROOT/".github/workflows/fr-retention.yml").read_text(encoding="utf-8"))
        self.assertNotIn("FR_ONE_TIME_FULL_CRAWL", (ROOT/".github/workflows/crawl.yml").read_text(encoding="utf-8"))
    def test_one_run_contains_15_crawl_and_15_plus_1_db(self):
        jobs=self.crawl["jobs"]
        self.assertEqual(jobs["crawl_shard"]["strategy"]["max-parallel"],"15")
        self.assertEqual(jobs["db_workers"]["strategy"]["matrix"]["index"],
                         [str(i) for i in range(1,16)])
        self.assertEqual(jobs["db_workers"]["strategy"]["max-parallel"],"15")
        self.assertEqual(jobs["db_plan"]["needs"],["ingest","report"])
        self.assertEqual(jobs["db_workers"]["env"]["GH_TOKEN"],"${{ github.token }}")
        self.assertIn("FR_DB_REPLAY_SOURCE",jobs["db_plan"]["env"])
        self.assertIn("FR_REPLAY_ONLY",jobs["final_gate"]["env"])
        self.assertIn("replay",self.crawl["on"]["workflow_dispatch"]["inputs"]["mode"]["options"])
        self.assertIn("rebuild_db",self.crawl["on"]["workflow_dispatch"]["inputs"]["mode"]["options"])
        self.assertIn("inputs.mode == 'rebuild_db'",jobs["db_merge"]["if"])
        self.assertEqual(jobs["db_merge"]["needs"],["db_plan","db_workers","db_recovery_plan","db_recovery_workers"])
        self.assertIn("!cancelled()",jobs["db_merge"]["if"])
        self.assertIn("needs.db_workers.result == 'success'",jobs["db_merge"]["if"])
        self.assertIn("db_stage_merge.py","\n".join(s.get("run","") for s in jobs["db_merge"]["steps"]))
        self.assertTrue(jobs["db_merge"]["name"].startswith("DB 16｜"))
        self.assertNotIn("db_publish",jobs)
        self.assertEqual(jobs["db_merge"]["concurrency"]["group"],"foodradar-database-publisher")
        self.assertIn("db_merge",jobs["final_gate"]["needs"])
        self.assertNotIn("db_publish",jobs["final_gate"]["needs"])
    def test_resume_starts_at_stage16_only_and_preserves_original_source(self):
        jobs=self.crawl["jobs"]
        self.assertIn("resume",self.crawl["on"]["workflow_dispatch"]["inputs"]["mode"]["options"])
        for job in ("discover_once","crawl_shard"):
            self.assertNotIn("resume",jobs[job]["if"])
        self.assertIn("inputs.mode == 'resume'",jobs["ingest"]["if"])
        self.assertIn("--source-run-id",str(jobs["ingest"]))
        self.assertIn("FR_DB_RESUME_SOURCE",jobs["db_plan"]["env"])
        self.assertIn("FR_RESUME_ONLY",jobs["final_gate"]["env"])
        self.assertIn("required=(INGEST REPORT DB_PLAN DB_MERGE)",str(jobs["final_gate"]))

    def test_db_failure_recovery_runs_only_after_original_15_end(self):
        jobs=self.crawl["jobs"]
        plan=jobs["db_recovery_plan"]
        self.assertEqual(plan["needs"],["db_plan","db_workers"])
        self.assertIn("needs.db_workers.result != 'success'",plan["if"])
        recover=jobs["db_recovery_workers"]
        self.assertEqual(recover["needs"],["db_plan","db_recovery_plan"])
        self.assertEqual(recover["strategy"]["fail-fast"],"false")
        self.assertEqual(recover["strategy"]["max-parallel"],"15")
        self.assertEqual(recover["env"]["FR_DB_WAVE"],"1")
        command="\\n".join(step.get("run","") for step in plan["steps"])
        self.assertIn("pool.requeue()",command)
        self.assertIn("result['remaining']",command)
        retry_command="\\n".join(step.get("run","") for step in recover["steps"])
        self.assertIn("-w01",retry_command)
        self.assertNotIn("heartbeat",retry_command)
        self.assertIn("needs.db_recovery_workers.result == 'success'",jobs["db_merge"]["if"])
        self.assertIn("DB_RECOVERY_WORKERS",str(jobs["final_gate"]))

    def test_same_run_receipt_verified_before_pool(self):
        jobs=self.crawl["jobs"]
        self.assertIn("FR_DB_SAME_RUN",jobs["db_plan"]["env"])
        self.assertIn("github.run_id",jobs["db_plan"]["env"]["SOURCE_RUN"])
        self.assertIn("needs.ingest.outputs.batch_id",jobs["db_plan"]["env"]["BATCH"])
        text="\n".join(s.get("run","") for s in jobs["db_plan"]["steps"])
        self.assertIn("db_stage_source.py",text)
        self.assertIn("db_stage_hf.py",text)
        code=(ROOT/"scripts/db_stage_plan.py").read_text(encoding="utf-8")
        self.assertIn("FR_DB_SAME_RUN",code)
        self.assertIn("validate_receipt",code)
        self.assertIn('same_run',code)
    def test_independent_workflow_runs(self):
        jobs=self.crawl["jobs"]
        self.assertNotIn("publish",jobs)
        self.assertNotIn("cleanup",jobs)
        self.assertNotIn("workflow_call",self.pages["on"])
        self.assertNotIn("workflow_call",self.clean["on"])
        self.assertNotIn("workflow_run", self.pages["on"])
        self.assertNotIn("workflow_run", self.clean["on"])
        self.assertIn("source_run_id", self.pages["on"]["workflow_dispatch"]["inputs"])
        self.assertIn("source_run_id", self.clean["on"]["workflow_dispatch"]["inputs"])
        self.assertIn("gh workflow run pages.yml", str(jobs["final_gate"]))
        self.assertIn("gh workflow run fr-retention.yml", str(self.pages["jobs"]["release"]))
        self.assertNotIn(".github/workflows/pages.yml", self.pages["on"]["push"]["paths"])
        self.assertIn("workflow_dispatch",self.pages["on"])
        self.assertEqual(self.clean["on"]["schedule"][0]["cron"],"0 19 * * *")
    def test_workflows_have_exclusive_responsibilities(self):
        jobs=self.crawl["jobs"]
        command="\n".join(s.get("run","") for s in jobs["db_merge"]["steps"])
        for needle in ("hf_retention.py restore","db_stage_merge.py","build_compact_web_db.py",
                       "publish_relational_overlay_v9.py"):
            self.assertEqual(command.count(needle),1,needle)
        self.assertNotIn("build_relational_overlay_v9.py",command)
        self.assertNotIn("slim_relational_sqlite.py",command)
        self.assertNotIn("--verify-only",command)
        self.assertIn('--activate --expected-batch "$BATCH"',command)
        page="\n".join(s.get("run","") for s in self.pages["jobs"]["release"]["steps"])
        for needle in ("hf_retention.py","db_stage_merge.py","build_compact_web_db.py","build_relational_overlay_v9.py",
                       "slim_relational_sqlite.py","publish_relational_overlay_v9.py","activate_relational_sqlite.py","DB/preview.json"):
            self.assertNotIn(needle,page)
        self.assertNotIn("HF_TOKEN",str(self.pages))
        self.assertNotIn("test_relational_main_browser.cjs",page)
        self.assertNotIn("test_pages_live_smoke.cjs",page)
        self.assertIn("DB/current.json",page)
        cleanup="\n".join(s.get("run","") for s in self.clean["jobs"]["cleanup"]["steps"])
        for needle in ("db_stage_merge.py","build_compact_web_db.py","build_relational_overlay_v9.py","publish_relational_overlay_v9.py","test_relational_main_browser.cjs"):
            self.assertNotIn(needle,cleanup)
        self.assertIn("hf_retention.py cleanup --dry-run",cleanup)
        self.assertIn("done=cleanup(HfApi",cleanup)
        self.assertIn("近12小時已有成功的03清理",cleanup)
        self.assertIn("--defer-final-validation",command)
        self.assertIn("cleanup_sqlite_previews.py",cleanup)

    def test_final_gate_rejects_skips(self):
        gate=self.crawl["jobs"]["final_gate"]
        self.assertIn("always()",gate["if"])
        for need in ("ingest","db_plan","db_workers","db_merge"):
            self.assertIn(need,gate["needs"])
        command="\n".join(s.get("run","") for s in gate["steps"])
        for need in ("INGEST","DB_PLAN","DB_WORKERS","DB_MERGE"):
            self.assertIn(need,command)
        self.assertIn('!= success',command.replace('" != success', '!= success'))
    def test_pages_deploys_without_business_or_browser_validation(self):
        command="\n".join(s.get("run","") for s in self.pages["jobs"]["release"]["steps"])
        self.assertNotIn("test_relational_main_browser.cjs",command)
        self.assertNotIn("test_pages_live_smoke.cjs",command)
        self.assertNotIn("playwright",command)
        self.assertNotIn("node --check",command)
        self.assertTrue(any(s.get("uses")=="actions/deploy-pages@v4" for s in self.pages["jobs"]["release"]["steps"]))
        self.assertNotIn("activate_relational_sqlite.py",command)
        self.assertIn("configure_sqlite_site.py",command)
        raw=(ROOT/"scripts/cleanup_sqlite_previews.py").read_text(encoding="utf-8")
        self.assertIn("DB/current.json",raw)
        self.assertIn("DB/preview.json",raw)
        self.assertIn("State/current",raw)
if __name__=="__main__":
    unittest.main()
