"""Offline contract tests for FR/FRT shared DB worker."""
import sys,unittest
from pathlib import Path
from unittest.mock import patch
from datetime import datetime,timezone
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db"),str(ROOT/"tests"),str(ROOT/"src/fr_db/tests")]
from dynamic_input import cached_ranges
from db_worker import compute_task
from db_store_result import compute_store
from test_db_store_result import SID, observation
class DynamicDBTests(unittest.TestCase):
    def test_ranges(self):
        calls=[]
        def read(a,n):
            calls.append((a,n));return bytes(range(100))[a:a+n]
        cached=cached_ranges(read,[(1,3),(5,2),(80,3)],gap=2)
        self.assertEqual(calls,[(1,6),(80,3)])
        self.assertEqual(cached(5,2),bytes([5,6]))
        with self.assertRaises(ValueError):cached(30,2)
    def test_prior_read_after_raw_decode(self):
        batch="20261125133219";doc=observation(100);order=[]
        def decode(*a):
            order.append("raw");return doc,False
        def history(*a):
            order.append("history");return None
        with patch("db_worker.decode_store_task",side_effect=decode),patch("db_worker.load_shop",side_effect=history):
            result=compute_task(SID,[batch],{batch:{SID:{}}},{batch:None},history_index={},
                retention_at=datetime(2026,12,1,tzinfo=timezone.utc))
        self.assertEqual(order,["raw","history"])
        self.assertEqual(result["retention"]["cutoff"],"2026-10-02T08:00:00+08:00")
        self.assertEqual(result["shop"][0]["store_uuid"],SID)
if __name__=="__main__":unittest.main()
