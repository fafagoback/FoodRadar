import unittest
from pathlib import Path
import yaml
class RunnerPoolWorkflowTests(unittest.TestCase):
    def test_workflow_pool_and_cancellation(self):
        root=Path(__file__).resolve().parents[1]
        for file in (root/".github/workflows").glob("*.yml"):
            self.assertNotIn("always()",file.read_text(),str(file))
        w=yaml.load((root/".github/workflows/crawl.yml").read_text(),Loader=yaml.BaseLoader)
        self.assertEqual(w["env"]["FR_QUEUE_BACKEND"],"runner")
        j=w["jobs"]
        for key,worker,source,wave,phase,consumer in [
            ("crawl_coordinator","crawl_shard","discover_once","0","crawl","ingest"),
            ("db_coordinator","db_workers","db_seed","0","db","db_recovery_plan"),
            ("db_recovery_coordinator","db_recovery_workers","db_recovery_plan","2","db","db_merge")]:
            self.assertIn(key,j[consumer]["needs"])
            self.assertIn(source,j[key]["needs"])
            self.assertNotIn(key,j[worker]["needs"])
            self.assertIn("pool-"+phase,str(j[key]["steps"]))
            coordinator_steps=str(j[key]["steps"])
            if (root/"frt/bootstrap.py").exists():
                self.assertIn("load_runner_pool.py --phase "+phase,coordinator_steps)
                self.assertIn("--wave "+wave,coordinator_steps)
            else:
                self.assertIn("-w"+wave+"-seed",coordinator_steps)
            self.assertIn("data/pool.sqlite",str(j[source]))
            self.assertEqual(j[worker]["strategy"]["max-parallel"],"15")
            self.assertEqual(j[worker]["strategy"]["fail-fast"],"false")
            self.assertNotIn("continue-on-error",j[worker])
            self.assertIn("pool-worker.yml",j[worker]["uses"])
            self.assertEqual(j[key]["env"]["FR_RUNNER_POOL_REPLACEMENT"],"1")
            self.assertEqual(j[key]["env"]["FR_RUNNER_POOL_GENERATIONS"],"16")
            self.assertEqual(j[worker]["with"]["phase"],phase)
            self.assertEqual(j[worker]["with"]["wave"],wave)
        if (root/"frt/bootstrap.py").exists():
            plan=j["crawl_recovery_plan"]
            self.assertEqual(set(plan["needs"]),{"discover_once","crawl_coordinator","crawl_shard"})
            self.assertIn("runner_pool.recovery_plan",str(plan["steps"]))
            self.assertIn("crawl_recovery_plan",j["crawl_recovery_coordinator"]["needs"])
            self.assertIn("crawl_recovery_plan",j["crawl_recovery_workers"]["needs"])
            self.assertEqual(j["crawl_recovery_workers"]["with"]["wave"],"1")
            self.assertEqual(j["crawl_recovery_workers"]["strategy"]["max-parallel"],"15")
            self.assertIn("crawl_recovery_workers",j["ingest"]["needs"])
            self.assertIn("crawl_recovery_coordinator",j["ingest"]["needs"])
            for wave in (2,3):
                plan=j[f"crawl_recovery_plan_{wave}"]
                coordinator=j[f"crawl_recovery_coordinator_{wave}"]
                workers=j[f"crawl_recovery_workers_{wave}"]
                self.assertIn(f"--wave {wave-1}",str(plan["steps"]))
                self.assertIn(f"-w{wave}-seed",str(plan["steps"]))
                self.assertEqual(coordinator["env"]["FR_CRAWL_WAVE"],str(wave))
                self.assertEqual(workers["with"]["wave"],str(wave))
                self.assertIn(f"crawl_recovery_workers_{wave}",j["ingest"]["needs"])
                self.assertIn(f"crawl_recovery_coordinator_{wave}",j["ingest"]["needs"])
        reusable=root/".github/workflows/pool-worker.yml"
        if not reusable.exists():reusable=root/"frt/.upstream-workflows/pool-worker.yml"
        chain=yaml.load(reusable.read_text(),Loader=yaml.BaseLoader)
        self.assertEqual(set(chain["on"]),{"workflow_call"})
        self.assertEqual(len(chain["jobs"]),16)
        for i in range(1,17):
            a=chain["jobs"][f"attempt_{i}"]
            self.assertEqual(a["continue-on-error"],"${{ github.repository == 'fafagoback/FoodRadar-TW' }}")
            retry=next(step for step in a["steps"] if step.get("id")=="retry")
            self.assertIn("failure()",retry["if"])
            self.assertIn('echo "retry=false"',retry["run"])
            self.assertIn("ATTEMPT_FAILED",retry["env"])
            worker=next(step for step in a["steps"] if step.get("id")=="worker")
            marker=next(step for step in a["steps"] if step.get("id")=="attempt_failed")
            self.assertIn("inputs.phase == 'crawl'",worker["continue-on-error"])
            self.assertEqual(marker["name"],"FR_INTERNAL_ATTEMPT_FAILED")
            self.assertLess(a["steps"].index(marker),a["steps"].index(retry))
            self.assertIn("steps.worker.outcome == 'failure'",marker["if"])
            self.assertIn("steps.attempt_failed.outcome == 'success'",retry["env"]["ATTEMPT_FAILED"])
            final=a["steps"][-1]
            self.assertEqual(final["run"],"exit 1")
            self.assertIn("steps.attempt_failed.outcome == 'success'",final["if"])
            self.assertIn("steps.retry.outputs.retry != 'true'" if i<16 else "&& (true)",final["if"])
            self.assertEqual(a["env"]["FR_RUNNER_POOL_GENERATION"],str(i))
            if i>1:
                self.assertEqual(a["needs"],f"attempt_{i-1}")
                self.assertIn("result == 'failure'",a["if"])
                self.assertIn("result == 'success'",a["if"])
                self.assertIn("outputs.retry != 'false'",a["if"])
                self.assertIn("!cancelled()",a["if"])
            self.assertIn("fr-pool-worker",str(a["steps"]))
        action=yaml.load((root/".github/actions/fr-pool-worker/action.yml").read_text(),Loader=yaml.BaseLoader)
        self.assertIn("fr-db-historical-inputs",str(action))
        self.assertIn("fr-worker-roster-",str(action))
        self.assertIn("fr-dynamic-crawl",str(action))
        self.assertIn("fr-runtime",str(action))
        self.assertNotIn("pip install",str(action))
        self.assertNotIn("npm install",str(action))
        runtime=yaml.load((root/".github/actions/fr-runtime/action.yml").read_text(),Loader=yaml.BaseLoader)
        self.assertIn("actions/cache/restore@v4",str(runtime))
        self.assertIn("actions/cache/save@v4",str(runtime))
        self.assertIn("python -m venv",str(runtime))
        self.assertIn("node_modules",str(runtime))
        for key in ("crawl_coordinator","crawl_recovery_coordinator","db_coordinator","db_recovery_coordinator"):
            self.assertIn("fr-runtime",str(j[key]["steps"]))
            self.assertNotIn("npm install",str(j[key]["steps"]))
        warm=j["discovery_plan"] if "discovery_plan" in j else j["discover_once"]
        self.assertIn("fr-runtime",str(warm["steps"]))
        self.assertIn("fr-runtime",str(j["db_plan"]["steps"]))
        self.assertNotIn("fr_clear_task_pool.py",str(j["discover_once"]))
        self.assertIn("load_runner_pool.py",str(j["ingest"]))
        self.assertIn("load_runner_pool.py",str(j["db_merge"]))
