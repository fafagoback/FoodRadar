"""Fixed concurrency and no adaptive learning in FR."""
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from worker_threads import MAX_WORKER_THREADS, db_threads, run_fixed

class FixedThreadTests(unittest.TestCase):
    def test_limit_is_eight(self):
        self.assertEqual(MAX_WORKER_THREADS,8)
    def test_db_cpu_cap(self):
        with patch.object(os,"sched_getaffinity",return_value=set(range(64)),create=True):
            self.assertEqual(db_threads(),8)
        with patch.object(os,"sched_getaffinity",return_value=set(range(2)),create=True):
            self.assertEqual(db_threads(),2)
    def test_process_each_store_once(self):
        results=[]
        run_fixed(range(20),lambda x:x,results.append)
        self.assertEqual(sorted(results),list(range(20)))

if __name__=="__main__":
    unittest.main()
