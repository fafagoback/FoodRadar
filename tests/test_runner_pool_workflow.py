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
            self.assertIn("-w"+wave+"-seed",str(j[key]["steps"]))
            self.assertIn("data/pool.sqlite",str(j[source]))
            self.assertEqual(j[worker]["strategy"]["max-parallel"],"15")
        self.assertNotIn("fr_clear_task_pool.py",str(j["discover_once"]))
        self.assertIn("load_runner_pool.py",str(j["ingest"]))
        self.assertIn("load_runner_pool.py",str(j["db_merge"]))
