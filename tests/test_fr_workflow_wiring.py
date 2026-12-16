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
    def test_three_formal_workflows_and_keepalive(self):
        names=sorted(p.name for p in (ROOT/".github/workflows").glob("*.yml"))
        self.assertEqual([n for n in names if n not in ("fr-integration-tests.yml","runner-pool-stress.yml")],
                         ["04_keepalive.yml","crawl.yml","fr-retention.yml","pages.yml","pool-worker.yml"])
        keepalive=load("04_keepalive.yml")
        self.assertEqual(set(keepalive["jobs"]),{"keepalive"})
        self.assertNotIn("push",keepalive["on"])
        self.assertNotIn("gh workflow run",str(keepalive["jobs"]))
    def test_scheduled_production_crawl_and_removed_lab(self):
        self.assertEqual(set(self.crawl["on"]),{"workflow_dispatch","push"})
        self.assertNotIn("schedule",self.crawl["on"])
        self.assertNotIn("schedule",self.pages["on"])
        self.assertNotIn("db-lab",self.crawl["jobs"])
        self.assertNotIn("db-lab",self.pages["jobs"])
        self.assertEqual(self.crawl["concurrency"]["group"],"foodradar-crawl-pipeline-v3")
        self.assertEqual(self.crawl["on"]["workflow_dispatch"]["inputs"]["mode"]["default"],"crawl")
        source=(ROOT/".github/workflows/crawl.yml").read_text(encoding="utf-8")
        self.assertNotIn("FR_RECOVER_DB_504",source)
        self.assertIn("github.event_name == 'schedule' || (github.event_name == 'workflow_dispatch' && inputs.mode == 'crawl')",source)
        pages_source=(ROOT/".github/workflows/pages.yml").read_text(encoding="utf-8")
        self.assertIn("actions/deploy-pages@v4",pages_source)
        self.assertNotIn("pages_live_smoke.cjs",pages_source)
        clean_source=(ROOT/".github/workflows/fr-retention.yml").read_text(encoding="utf-8")
        self.assertIn("requirements-retention.txt",clean_source)
        self.assertNotIn("-r requirements.txt",clean_source)
    def test_fresh_crawl_starts_without_old_run_scan(self):
        steps=self.crawl["jobs"]["discover_once"]["steps"]
        self.assertEqual(steps[0]["uses"],"actions/checkout@v4")
        self.assertNotIn("fr_clear_task_pool.py",str(steps))
        self.assertNotIn("per_page=100",str(steps))
        self.assertNotIn("force-cancel",str(steps))
        self.assertEqual(self.crawl["concurrency"]["cancel-in-progress"],"false")
    def test_consistent_production_workflow_names(self):
        for workflow, name in (
            (self.crawl, "FoodRadar 01｜資料爬取與更新"),
            (self.pages, "FoodRadar 02｜網站部署"),
            (self.clean, "FoodRadar 03｜儲存空間清理"),
        ):
            self.assertEqual(workflow["name"], name)
            self.assertTrue(workflow["run-name"].startswith(name + "｜#"))
            if workflow is self.clean:
                self.assertNotIn("push", workflow["on"])
        self.assertEqual(self.pages["on"]["push"]["branches"],["main"])
        self.assertIn("web/**",self.pages["on"]["push"]["paths"])
        self.assertNotIn("PURGE_FR_67_RUNS", (ROOT/".github/workflows/fr-retention.yml").read_text(encoding="utf-8"))
        self.assertNotIn("FR_ONE_TIME_FULL_CRAWL", (ROOT/".github/workflows/crawl.yml").read_text(encoding="utf-8"))
    def test_one_run_contains_15_crawl_and_15_db_and_publish(self):
        jobs=self.crawl["jobs"]
        self.assertEqual(jobs["crawl_shard"]["strategy"]["max-parallel"],"15")
        self.assertNotIn("recover_shard", jobs)
        self.assertNotIn("plan_recovery", jobs)
        self.assertNotIn("FOODRADAR_SECTION_THREADS", str(jobs["crawl_shard"]))
        self.assertEqual(jobs["db_workers"]["strategy"]["matrix"]["index"],[str(i) for i in range(1,16)])
        self.assertEqual(jobs["db_workers"]["strategy"]["max-parallel"],"15")
        self.assertEqual(set(jobs["db_workers"]["needs"]),{"db_seed","db_plan","ingest"})
        self.assertIn("src/fr_db/hf_plan.py",str(jobs["db_plan"]))
        self.assertIn("src/fr_db/hf_index.py",str(jobs["raw_index"]))
        self.assertIn("pool-worker.yml",jobs["db_workers"]["uses"])
        self.assertNotIn("frt-input-part-",str(jobs["db_workers"]))
        self.assertIn("fr-db-historical-inputs",(ROOT/".github/actions/fr-pool-worker/action.yml").read_text())
        self.assertIn("src/fr_db/db_16.py",str(jobs["db_merge"]))
        self.assertNotIn("db_publish",jobs)
        self.assertEqual(jobs["db_merge"]["concurrency"]["group"],"foodradar-database-publisher")
        self.assertIn("rm -rf -- data/db-artifacts",str(jobs["db_merge"]))
        self.assertIn("src/fr_db/prepare_release.py",str(jobs["db_merge"]))
        self.assertIn("src/fr_db/publish_release.py",str(jobs["db_merge"]))
    def test_resume_starts_at_stage16_only_and_preserves_original_source(self):
        jobs=self.crawl["jobs"]
        self.assertIn("resume",self.crawl["on"]["workflow_dispatch"]["inputs"]["mode"]["options"])
        for job in ("discover_once","crawl_shard"):
            self.assertNotIn("resume",jobs[job]["if"])
        self.assertIn("inputs.mode == 'resume'",jobs["ingest"]["if"])
        self.assertIn("--source-run-id",str(jobs["ingest"]))
        self.assertIn("FR_DB_RESUME_SOURCE",jobs["db_plan"]["env"])
        self.assertIn("FR_RESUME_ONLY",jobs["final_gate"]["env"])
        self.assertIn("required=(INGEST DB_PLAN)",str(jobs["final_gate"]))

    def test_db_failure_recovery_runs_only_after_original_15_end(self):
        jobs=self.crawl["jobs"]
        self.assertEqual(jobs["db_recovery_plan"]["needs"],["db_seed","db_workers","db_coordinator"])
        self.assertIn("src/fr_db/recover_db.py",str(jobs["db_recovery_plan"]))
        self.assertEqual(set(jobs["db_recovery_workers"]["needs"]),{"db_seed","db_recovery_plan","db_plan","ingest"})
        self.assertEqual(jobs["db_recovery_workers"]["strategy"]["max-parallel"],"15")
        self.assertEqual(set(jobs["db_recovery_plan_3"]["needs"]),{"db_seed","db_recovery_plan","db_recovery_workers","db_recovery_coordinator"})
        self.assertIn("needs.db_recovery_plan_3.result == 'success'",jobs["db_merge"]["if"])
        self.assertIn("needs.db_recovery_workers_3.result == 'success'",jobs["db_merge"]["if"])
        self.assertIn("db_recovery_coordinator_3",jobs["db_merge"]["needs"])
        self.assertEqual(jobs["db_recovery_workers_3"]["strategy"]["max-parallel"],"15")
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
        self.assertIn("src/fr_db/db_16.py",str(jobs["db_merge"]))
        self.assertIn("src/fr_db/prepare_release.py",str(jobs["db_merge"]))
        self.assertIn("src/fr_db/publish_release.py",str(jobs["db_merge"]))
        for workflow in (self.pages,self.clean):
            self.assertNotIn("src/fr_db/db_worker.py",str(workflow))
            self.assertNotIn("src/fr_db/prepare_release.py",str(workflow))
        self.assertIn("hf_cleanup",str(self.clean))
        self.assertIn("DB/current.json",str(self.pages))
    def test_final_gate_rejects_skips(self):
        gate=self.crawl["jobs"]["final_gate"]
        self.assertIn("!cancelled()",gate["if"])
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
