"""Exact reviewed legacy migrations and fail-closed current checkpoint handling."""
from __future__ import annotations
import sys,unittest
from pathlib import Path
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from state_checkpoint import compatible_direct_contract,direct_contract_digest

class CompactMigrationTests(unittest.TestCase):
    def check(self,current,previous,repo="hub-google/FoodRadar",fmt="foodradar-checkpoint-v4"):
        with patch("state_checkpoint.direct_contract_digest",return_value=current), \
             patch("state_checkpoint.retention_predecessor",return_value=None), \
             patch("state_checkpoint._historical_digest",side_effect=OSError("no legacy Git history")):
            return compatible_direct_contract({"format":fmt,"repo_id":repo,"contract_digest":previous},ROOT)

    def test_only_exact_historical_fingerprints_are_reused(self):
        # These are the audited historical transitions, not a claim that
        # every new source revision is a reviewed v4 migration successor.
        cases=(
            ("b97d6422936d64504a7e909f1570d3f63570f73aecb1316f6cb14cd3d8d82e64",
             "1d1eadfe2ddcc7c726f72519e951c11505b09984ce959490b70e19d831323c73","hub-google/FoodRadar"),
            ("2d1aa8346acc8190b8fa5b4a8fb9dca1f9a0d931f51bfe72e4e627fb5d61a174",
             "f00f062980735e9a2de115caeeb02d120cf1633b4a87f76a5a7976a6642933f8","hub-google/Foodradar-TW"),
            ("03ff7191e793860b924c7ba1e95110bc485454b3b01197d4e7a4dada323529fc",
             "437f19df3410f2382d21694a546a4a2cbf87adb27d21094332aee020cb85f7aa","hub-google/FoodRadar"),
        )
        for current,previous,repo in cases:
            with self.subTest(current=current):
                self.assertTrue(self.check(current,previous,repo))
                self.assertFalse(self.check(current,"0"*64,repo))
                self.assertFalse(self.check("0"*64,previous,repo))
                self.assertFalse(self.check(current,previous,repo,fmt="invalid"))
        self.assertFalse(self.check(cases[-1][0],cases[-1][1],"hub-google/Foodradar-TW"))

    def test_actual_current_checkpoint_requires_exact_fingerprint(self):
        actual=direct_contract_digest(ROOT)
        self.assertTrue(compatible_direct_contract({"format":"foodradar-checkpoint-v4","contract_digest":actual},ROOT))
        self.assertFalse(self.check(actual,"0"*64))
        self.assertFalse(self.check(actual,actual,fmt="invalid"))

if __name__=="__main__":
    unittest.main()
