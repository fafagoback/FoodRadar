import os,sys,unittest
from pathlib import Path
from unittest.mock import patch
sys.path[:0]=[str(Path(__file__).resolve().parents[1]/"src"),str(Path(__file__).resolve().parents[1]/"scripts")]
from pool_identity import identity,pool_args
import reuse_run_artifact as reuse
class ResumeIdentity(unittest.TestCase):
    @patch.dict(os.environ,{"GITHUB_RUN_ID":"200","GITHUB_RUN_ATTEMPT":"2","FR_POOL_RESUME_RUN":""})
    def test_same_run(self):
        self.assertEqual(identity(),("200",1))
        self.assertEqual(pool_args("200",1),{"pool_run_id":"200","pool_attempt":1})
        with self.assertRaises(ValueError):identity({"pool_run_id":"100"})
    @patch.dict(os.environ,{"GITHUB_RUN_ID":"200","GITHUB_RUN_ATTEMPT":"1","FR_POOL_RESUME_RUN":"100"})
    def test_explicit_original_run(self):
        self.assertEqual(identity(),("100",1))
        self.assertEqual(identity({"pool_run_id":"100","pool_attempt":1}),("100",1))
        self.assertEqual(pool_args("100",1),{"pool_run_id":"100","pool_attempt":1})
        with self.assertRaises(ValueError):identity({"pool_run_id":"99"})
    @patch.dict(os.environ,{"GITHUB_RUN_ID":"200","GITHUB_REPOSITORY":"owner/repo","FR_POOL_RESUME_RUN":"100"})
    def test_only_stopped_main_workflow(self):
        import json
        run={"id":100,"head_branch":"main","path":".github/workflows/crawl.yml","status":"completed","conclusion":"failure"}
        with patch.object(reuse,"api",return_value=json.dumps(run)):self.assertEqual(reuse.resume_source(),"100")
        run["status"]="in_progress"
        with patch.object(reuse,"api",return_value=json.dumps(run)),self.assertRaises(ValueError):reuse.resume_source()
