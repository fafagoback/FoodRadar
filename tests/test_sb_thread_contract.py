"""Production settings and store-only queue contract."""
import unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]

class SupabaseThreadContract(unittest.TestCase):
    def test_eight_fixed_threads_and_no_sb_setting(self):
        src=(ROOT/"src"/"batch_crawl.py").read_text()
        workflow=(ROOT/".github/workflows/crawl.yml").read_text()
        self.assertIn('worker_threads = MAX_WORKER_THREADS',src)
        self.assertNotIn('FOODRADAR_INITIAL_THREADS',src)
        self.assertNotIn('save_crawl_settings.py',workflow)
        self.assertNotIn('initial_threads:',workflow)

    def test_no_legacy_git_queue_fallback(self):
        import os,sys
        from unittest.mock import patch
        sys.path.insert(0,str(ROOT/"src"))
        from dynamic_crawl import runtime_queue
        with patch.dict(os.environ,{"FR_QUEUE_BACKEND":"git","GITHUB_RUN_ID":"test"}):
            with self.assertRaisesRegex(RuntimeError,"FR_QUEUE_BACKEND must be sb or runner"):
                runtime_queue()

    def test_native_categories_not_enqueued(self):
        src=(ROOT/"src"/"sb_task_pool.py").read_text()
        self.assertNotIn('self._rpc("split"',src)
        self.assertIn('Only whole-store tasks are accepted',
                      (ROOT/"src"/"batch_crawl.py").read_text())
if __name__=="__main__":unittest.main()
