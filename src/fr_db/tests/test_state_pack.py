import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "tests"), str(ROOT / "src/fr_db")]

from compact_direct import CompactStore
from db_store_result import compute_store, write_store
from state_pack import write_pack, read_index, load_shop
from test_db_store_result import SID, observation


class IncrementalPackTests(unittest.TestCase):
    def test_sharded_state_is_read_by_store_and_price_history_survives(self):
        batch = "20261125133219"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = root / "working.db"
            part = CompactStore(db, empty=True)
            result = compute_store(SID, [(batch, observation(100), False)])
            write_store(part, result)
            part.set_globals({"latest_batch": batch}, [(batch, "2026-11-25T13:32:19+08:00", 1, 1, 0, 0)])
            part.flush()
            old = part.read_shop(SID)
            part.close()
            pack, idx = root / "state.pack.zst", root / "state.index.json.zst"
            receipt = write_pack(db, pack, idx)
            self.assertEqual(receipt["stores"], 1)
            lookup = read_index(idx.read_bytes())
            data = pack.read_bytes()
            shop = load_shop(SID, lookup, lambda offset, size: data[offset:offset+size])
            self.assertEqual(shop[0], old[0])
            self.assertEqual(shop[1], old[1])
            self.assertEqual(shop[2], [list(x) for x in old[2]])
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                load_shop(SID, lookup, lambda offset, size: b"bad")
            more = compute_store(SID, [("20261126133219", observation(200), False)],
                                 prior_shop=shop, prior_metadata=receipt["metadata"],
                                 prior_batches=receipt["batches"])
            self.assertEqual(more["store_uuid"], SID)
            self.assertGreaterEqual(len(more["shop"][2]), len(old[2]))


if __name__ == "__main__":
    unittest.main()
