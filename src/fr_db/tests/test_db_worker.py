import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[3]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"tests"),str(ROOT/"src/fr_db"),str(ROOT/"src/fr_db/tests")]
from db_worker import compute_task
from db_store_result import compute_store
from test_db_store_result import SID, observation


class WorkerPricingTests(unittest.TestCase):
    def test_price_history_computed_inside_store_worker(self):
        batches=["20261121133219","20261122133219","20261123133219"]
        snapshots=[(b,observation(price),False) for b,price in zip(batches,[100,150,100])]
        expected=compute_store(SID,snapshots)
        indices={b:{SID:{"batch_id":b}} for b in batches}
        seen=[]
        def decode(entry,read_range):
            b=entry["batch_id"]
            seen.append(b)
            return observation({"20261121133219":100,"20261122133219":150,
                                "20261123133219":100}[b]),False
        with patch("db_worker.decode_store_task",side_effect=decode):
            actual=compute_task(SID,batches,indices,{b:lambda start,length:None for b in batches})
        self.assertEqual(seen,batches)
        self.assertEqual(actual["shop"],expected["shop"])

    def test_missing_batch_marks_census_miss_not_fake_price(self):
        b1,b2="20261121133219","20261122133219"
        indices={b1:{SID:{"batch_id":b1}},b2:{}}
        with patch("db_worker.decode_store_task",return_value=(observation(100),False)):
            result=compute_task(SID,[b1,b2],indices,{b1:lambda x,y:None,b2:lambda x,y:None})
        self.assertEqual(result["store_uuid"],SID)
        self.assertTrue(result["shop"])


if __name__=="__main__":
    unittest.main()
