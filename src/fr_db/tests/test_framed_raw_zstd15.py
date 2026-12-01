"""Verify ZSTD-15 framed Raw archive, zero-recompression concat, and direct Range decode."""
import hashlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "src/fr_db"), str(ROOT / "frt/tests")]

from hf_index import RemoteRange, read_index
from raw_archive import FRAMED_RAW_FORMAT, FramedRawReader, FramedRawWriter
from raw_store_input import decode_store_task


class FramedRawZstd15Tests(unittest.TestCase):
    def test_worker_frames_concat_and_direct_store_range_decode(self):
        sid1 = "ffffffff-ffff-4fff-8fff-ffffffffffff"
        sid2 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
        b1_a = b'{"data":{"title":"Store1"}}'
        b1_b = b'{"data":{"catalog":true}}'
        b2_a = b'{"data":{"title":"Store2"}}'
        feed_b = b'{"data":{"feedItems":[]}}'

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. Worker 0 compresses its own store into ZSTD-15 frames
            w0_frames = root / "w0.frames.zst"
            with FramedRawWriter(w0_frames) as w0:
                w0.add_store_group(sid1, [
                    ("stores/s1.body", b1_a, hashlib.sha256(b1_a).hexdigest()),
                    ("catalog/c1.body", b1_b, hashlib.sha256(b1_b).hexdigest()),
                ])
                w0_res = w0.finalize(batch_id="20261201120000")

            # 2. Runner 16 zero-recompression appends worker frames + adds feed/non-db
            cap_frames = root / "capture.frames.zst"
            cap_index = root / "capture.index.json.zst"
            with FramedRawWriter(cap_frames, cap_index) as master:
                master.add_non_db("feed/shard-00/p1/page-0001.body", feed_b, hashlib.sha256(feed_b).hexdigest())
                master.append_verified_worker_frames(
                    w0_frames,
                    w0_res["index"],
                    {
                        "stores/s1.body": hashlib.sha256(b1_a).hexdigest(),
                        "catalog/c1.body": hashlib.sha256(b1_b).hexdigest(),
                    },
                )
                master.add_store_group(sid2, [
                    ("stores/s2.body", b2_a, hashlib.sha256(b2_a).hexdigest()),
                ])
                final_res = master.finalize(batch_id="20261201120000")

            self.assertEqual(len(final_res["index"]["stores"]), 2)
            self.assertIn("feed/shard-00/p1/page-0001.body", final_res["index"]["non_db_responses"])

            # 3. Full lossless readback via FramedRawReader
            with FramedRawReader(cap_frames, cap_index) as reader:
                self.assertEqual(reader.extractfile("stores/s1.body").read(), b1_a)
                self.assertEqual(reader.extractfile("catalog/c1.body").read(), b1_b)
                self.assertEqual(reader.extractfile("stores/s2.body").read(), b2_a)
                self.assertEqual(reader.extractfile("feed/shard-00/p1/page-0001.body").read(), feed_b)

            # 4. Direct DB worker Range decode (1 HTTP Range per store frame)
            with cap_index.open("rb") as f:
                idx = read_index(f)
            self.assertEqual(idx["format"], "foodradar-raw-frames-index-v2")
            raw_bytes = cap_frames.read_bytes()
            range_calls = []

            def read_range(offset, size):
                range_calls.append((offset, size))
                return raw_bytes[offset:offset + size]

            task1 = {
                "batch_id": "20261201120000",
                "excluded": False,
                "captures": [{"store_uuid": sid1, "store_url": "https://www.ubereats.com/tw/store/a/" + sid1,
                              "success": True, "response_path": "stores/s1.body",
                              "catalog_complete": True,
                              "catalog_responses": [{"path": "catalog/c1.body"}]}],
                "responses": idx["stores"][sid1],
            }
            with patch("raw_capture._decode_verified_store",
                       side_effect=lambda row, sid, batch, body, pages: {"store_uuid": sid, "body": body, "pages": pages}):
                doc, excluded = decode_store_task(task1, read_range)
            self.assertFalse(excluded)
            self.assertEqual(doc["body"], b1_a)
            self.assertEqual(doc["pages"], [b1_b])
            self.assertEqual(len(range_calls), 1)  # 2 responses in 1 store frame = 1 Range call!

    def test_remote_range_allows_framed_raw_only(self):
        r = RemoteRange("hub-google/Foodradar-TW", "Raw/20261201120000/capture.frames.zst")
        self.assertTrue(r.url.endswith("/Raw/20261201120000/capture.frames.zst"))
        with self.assertRaisesRegex(ValueError, "Unsafe staging path"):
            RemoteRange("hub-google/Foodradar-TW", "Raw/20261201120000/other.zst")


if __name__ == "__main__":
    unittest.main()
