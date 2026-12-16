"""Future canonical file selection never sacrifices evidence or read speed."""
import unittest,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from storage_policy import is_better,MIN_SAVING_FRACTION,MAX_LATENCY_RATIO
BASE={"open_ms":80,"scan_ms":685,"state_p95_us":244,
      "history_p95_us":72,"pair_p95_us":333}
class StoragePolicyTests(unittest.TestCase):
    def test_actual_fr_repack_is_eligible(self):
        observed={"open_ms":72,"scan_ms":695,"state_p95_us":265,
                  "history_p95_us":69,"pair_p95_us":335}
        self.assertTrue(is_better(18196480,17308672,BASE,observed))
    def test_cross_store_pool_with_large_slowdown_is_rejected(self):
        slow={"open_ms":105,"scan_ms":840,"state_p95_us":315,
              "history_p95_us":70,"pair_p95_us":391}
        self.assertFalse(is_better(18196480,17387520,BASE,slow))
    def test_larger_candidate_fails(self):
        self.assertFalse(is_better(18196480,18196480,BASE,BASE))
    def test_small_saving_fails(self):
        self.assertFalse(is_better(18196480,18000000,BASE,BASE))
    def test_missing_metric_fails_closed(self):
        self.assertFalse(is_better(18196480,17000000,BASE,{"open_ms":3}))
    def test_policy_is_not_a_fixed_absolute_file_size_limit(self):
        self.assertTrue(is_better(100_000_000,95_000_000,BASE,BASE))
if __name__=="__main__":unittest.main()
