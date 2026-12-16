import sys
import unittest
from pathlib import Path
from datetime import datetime,timezone,timedelta

ROOT=Path(__file__).resolve().parents[3]
sys.path[:0]=[str(ROOT/"src/fr_db")]
from hf_cleanup import selection,require_deployed_db
from unittest.mock import patch
import io,json

class CleanupTests(unittest.TestCase):
    def test_refuse_stale_pages_version(self):
        db={"batch":"20261201120000","sha256":"a"*64}
        with patch("hf_cleanup.urlopen",return_value=io.BytesIO(json.dumps({"batch":db["batch"],"db_sha256":"b"*64}).encode())):
            with self.assertRaisesRegex(RuntimeError,"does not match"):
                require_deployed_db(db)
        with patch("hf_cleanup.urlopen",return_value=io.BytesIO(json.dumps({"batch":db["batch"],"db_sha256":db["sha256"]}).encode())):
            self.assertEqual(require_deployed_db(db)["db_sha256"],db["sha256"])

    def test_keep_one_live_sqlite_unexpired_raw_and_current_state(self):
        latest="20261130191406"
        db={"format":"foodradar-relational-overlay-v9","batch":latest,
            "sha256":"a"*64,"path":f"DB/previews/{latest}/aaaaaaaaaaaaaaaa/catalog.db"}
        state={"batch_id":latest,"db":{"sha256":"a"*64},"state":{
            "pack":{"path":f"State/versions/{latest}/stores.pack.zst"},
            "index":{"path":f"State/versions/{latest}/stores.index.json.zst"}}}
        old_db="DB/previews/20261001000000/bbbbbbbbbbbbbbbb/catalog.db"
        old_raw="Raw/20260901000000/capture.tar.gz"
        recent_raw=f"Raw/{latest}/capture.tar.gz"
        stale_state="State/versions/20261001000000/stores.pack.zst"
        stage="Stage/db/123/20261130191406/evidence.frames.zst"
        others={db["path"],old_db,old_raw,recent_raw,stale_state,stage,
                *(r["path"] for r in state["state"].values())}
        target=selection(others,db,state,"123",now=datetime(2026,12,1,tzinfo=timezone(timedelta(hours=8))))
        self.assertEqual(set(target),{old_db,old_raw,stale_state,stage})
        with self.assertRaisesRegex(ValueError,"provenance"):
            selection(others,db,{**state,"batch_id":"20261127071423"},"123")


if __name__=="__main__":
    unittest.main()
