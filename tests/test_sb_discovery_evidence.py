import hashlib
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from discovery_evidence import compact_for_upload, manifest_digest, read_manifest
from dynamic_crawl import shared_identity, verify_queue
from crawl_queue import initial_state
from stream_ingest import select_feed_artifact


class SBDiscoveryEvidenceTests(unittest.TestCase):
    def test_compact_upload_contains_no_second_roster_and_preserves_identity(self):
        sid = "11111111-1111-4111-8111-111111111111"
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            rel = "feed/shard-00/foodradar/page-0001-attempt-01-status-200.body"
            raw = folder / "raw" / rel
            raw.parent.mkdir(parents=True)
            items = [{"storeUuid": sid, "actionUrl": "/store/test/" + sid, "title": "Test shop"}]
            raw.write_text(json.dumps({"data": {"feedItems": items, "meta": {"hasMore": False}}}))
            from feed_core import extract_stores_from_feed
            point = {"id": "foodradar", "latitude": 25.12, "longitude": 121.53, "county": "台北市"}
            store = {**extract_stores_from_feed(items)[0], "store_uuid": sid,
                     "discovered_points": [{"point_id": point["id"], "lat": 25.12,
                                            "lon": 121.53, "county": "台北市"}]}
            doc = {"format": "foodradar-shared-feed-v1", "assignment_mode": "dynamic",
                   "roster_source": "sb", "run_attempt": 2, "run_id": "123", "source_sha": "abc",
                   "owner_count": 15, "ownership": None, "latitude": 25.12, "longitude": 121.53,
                   "feed_pages": 1, "stores": [store], "workload_weights": {sid: 42},
                   "section_workload_weights": {}, "raw_checksums": {rel: hashlib.sha256(raw.read_bytes()).hexdigest()},
                   "discovery_coverage": {"scope": "single", "plan": [point],
                                          "reports": [{"point_id": "foodradar", "pages": 1, "stores": 1}]}}
            path = folder / "discovery.json"
            path.write_text(json.dumps(doc, ensure_ascii=False))
            with patch.dict(os.environ, {"GITHUB_RUN_ID": "123", "GITHUB_SHA": "abc", "GITHUB_RUN_ATTEMPT": "2"}):
                _, digest, ids = shared_identity(path)
                state = initial_state("123", digest[:16], "abc", ids, {sid: 42})
                self.assertEqual(compact_for_upload(path), digest)
                self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), digest)
                uploaded = json.loads(path.read_bytes())
                self.assertNotIn("stores", uploaded)
                self.assertNotIn("workload_weights", uploaded)
                self.assertNotIn(sid, path.read_text())
                self.assertEqual(read_manifest(path)["stores"], [store])
                shared, new_digest, new_ids = shared_identity(path)
                verify_queue(state, shared, new_digest, new_ids)
                self.assertEqual(manifest_digest(path), digest)
                with patch.dict(os.environ, {"GITHUB_RUN_ATTEMPT": "1"}):
                    with self.assertRaisesRegex(ValueError, "another run attempt"):
                        shared_identity(path)
                raw.write_bytes(b"tampered")
                with self.assertRaisesRegex(ValueError, "checksum"):
                    read_manifest(path)

    def test_second_attempt_ignores_old_artifact(self):
        old = {"name": "foodradar-shared-feed-" + "a" * 16, "id": 1, "expired": False,
               "created_at": "2026-12-01T00:00:00Z"}
        current = {"name": "foodradar-shared-feed-" + "b" * 16, "id": 2, "expired": False,
                   "created_at": "2026-12-01T01:00:05Z"}
        self.assertEqual(select_feed_artifact([old, current], epoch="b" * 16), current)
        self.assertEqual(select_feed_artifact([old, current], started_at="2026-12-01T01:00:00Z",
                                             completed_at="2026-12-01T01:00:10Z"), current)
        with self.assertRaises(ValueError):
            select_feed_artifact([old, current], epoch="c" * 16)
        with self.assertRaises(ValueError):
            select_feed_artifact([current, current], epoch="b" * 16)


if __name__ == "__main__":
    unittest.main()
