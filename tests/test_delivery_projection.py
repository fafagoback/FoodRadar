import copy
import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from fr_db.delivery_projection import project_verified_discovery, build_delivery_index, validate_roster, resolve_scope

A = "00000000-0000-0000-0000-000000000001"
B = "00000000-0000-0000-0000-000000000002"
C = "00000000-0000-0000-0000-000000000003"
IDENTITY = {"batch_id":"20261203120000", "source_run_id":"123", "source_sha":"a"*40,
            "discovery_sha256":"b"*64, "raw_receipt_sha256":"c"*64}


class DeliveryProjectionTests(unittest.TestCase):
    def setUp(self):
        self.shared = {"run_id":"123", "source_sha":"a"*40, "feed_pages":2, "discovery_coverage":{
            "plan":[{"id":"p1","latitude":25.0,"longitude":121.5},
                    {"id":"p2","latitude":25.02,"longitude":121.5}],
            "reports":[{"point_id":"p1","pages":1,"stores":2},{"point_id":"p2","pages":1,"stores":1}]}}
        p1 = {"point_id":"p1","lat":25.0,"lon":121.5}
        p2 = {"point_id":"p2","lat":25.02,"lon":121.5}
        self.discovered = {A:{"store_uuid":A,"discovered_points":[p1]},
                           B:{"store_uuid":B,"discovered_points":[p1,p2]}}

    def test_union_and_no_second_distance_cap(self):
        roster = project_verified_discovery(self.shared, self.discovered, IDENTITY)
        index = build_delivery_index(roster, IDENTITY, {A:1, B:2, C:3})
        self.assertEqual(resolve_scope({1:(25.01,121.5,True),2:(25.10,121.5,True),
            3:(25.03,121.5,True),4:(25.12,121.5,True)}, index,25,121.5,5), ({1,3},{2}))

    def test_unknown_coordinate_and_inactive(self):
        index = build_delivery_index(project_verified_discovery(self.shared,self.discovered,IDENTITY),
                                     IDENTITY,{A:1,B:2})
        self.assertEqual(resolve_scope({1:(None,None,True),2:(25.01,121.5,False)},
                                       index,25,121.5,5),(set(),{1}))

    def test_batch_mismatch_and_tampering(self):
        roster = project_verified_discovery(self.shared,self.discovered,IDENTITY)
        with self.assertRaises(ValueError):
            validate_roster(roster,{**IDENTITY,"batch_id":"20261204120000"})
        roster["points"][0][3].append(C)
        with self.assertRaises(ValueError):
            validate_roster(roster,IDENTITY)

    def test_incomplete_coverage_rejected(self):
        self.shared["discovery_coverage"]["reports"][0]["stores"] = 3
        with self.assertRaises(ValueError):
            project_verified_discovery(self.shared,self.discovered,IDENTITY)

    def test_unmapped_store_report(self):
        index = build_delivery_index(project_verified_discovery(self.shared,self.discovered,IDENTITY),
                                     IDENTITY,{A:1})
        self.assertEqual(index["unmapped_store_count"],1)

    def test_radius_bounds_unchanged(self):
        with self.assertRaises(ValueError):
            resolve_scope({}, {"points":[]},25,121.5,5.1)


if __name__ == "__main__":
    unittest.main()
