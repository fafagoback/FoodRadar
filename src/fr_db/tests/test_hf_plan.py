import sys
import unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[3]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db")]
from hf_plan import select_batches

P=["Raw/20261126072649/manifest.json","Raw/20261126172115/manifest.json",
   "Raw/20261127071423/manifest.json","Raw/20261130191406/manifest.json",
   "Raw/latest.json","DB/current.json"]

class BatchPlanTests(unittest.TestCase):
    def test_initial_and_incremental_separate_history(self):
        first=select_batches(P,through_batch="20261127071423")
        self.assertEqual(len(first),3)
        increment=select_batches(P,previous={"batch_id":"20261127071423"})
        self.assertEqual(increment,["20261130191406"])
        self.assertEqual(select_batches(P,previous={"batch_id":"20261130191406"}),[])
    def test_invalid_cutoff_and_missing_raw_rejected(self):
        with self.assertRaises(ValueError):
            select_batches(P,through_batch="Nov 30")
        with self.assertRaises(ValueError):
            select_batches(P,previous={"batch_id":"20261130191406"},through_batch="20261127071423")
        with self.assertRaises(RuntimeError):
            select_batches(["DB/current.json"])


if __name__=="__main__":
    unittest.main()
