import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db"),str(ROOT/"scripts")]
from fr_db import serving_delivery as sd

class ServingDeliveryTests(unittest.TestCase):
    def test_existing_roster_does_not_depend_on_current_grid(self):
        batch="20261207120000"
        identity={"batch_id":batch,"raw_receipt_sha256":"receipt"}
        plan={"batch_id":batch,"delivery_artifact":{"run_id":"123","identity":identity,
              "roster_sha256":"roster","raw_manifest_sha256":"manifest"}}
        for count in (1558,1694,1):
            roster={"points":[[str(i),25,121,[]] for i in range(count)]}
            with patch.object(sd.subprocess,"run") as run, patch.object(sd.Path,"read_text") as read, \
                 patch.object(sd,"digest",side_effect=["roster","receipt"]), \
                 patch.object(sd,"read_roster",return_value=roster), \
                 patch.dict(os.environ,{"GITHUB_REPOSITORY":"example/FoodRadar-TW"}):
                run.return_value.returncode=0
                read.side_effect=[json.dumps({"discovery_points":[]}),json.dumps({"manifest_sha256":"manifest"})]
                self.assertIs(sd.delivery_for_plan(plan),roster)

    def test_expired_roster_uses_capture_coordinates_not_latest_grid(self):
        cfg={"discovery_points":[{"id":"new"}]}
        with patch.dict(os.environ,{"GITHUB_REPOSITORY":"example/FoodRadar-TW"}), \
             patch.object(sd.subprocess,"check_output",side_effect=[
                 '{"scan_points_csv":"old.csv"}',"id,latitude,longitude,county\n7,25,121,台北市\n"]) as get:
            self.assertEqual(sd._raw_source_points(cfg,"a"*40),
                [{"id":"7","latitude":25.0,"longitude":121.0,"county":"台北市"}])
            self.assertIn("ref="+"a"*40,get.call_args.args[0][2])

if __name__=="__main__":
    unittest.main()
