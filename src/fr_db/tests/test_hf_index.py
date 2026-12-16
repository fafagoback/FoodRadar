"""Prove archived Raw routing and HTTP Range isolation without network access."""
import io
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
import zstandard as zstd

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "src/fr_db"), str(ROOT / "frt/tests")]
from hf_index import make_index, read_index, RemoteRange
from raw_store_input import decode_store_task
from test_raw_store_input import fixture


class IndexTests(unittest.TestCase):
    def test_index_validates_all_raw_and_read_isolated_store(self):
        body, manifest = fixture()
        frames, index = io.BytesIO(), io.BytesIO()
        report = make_index(io.BytesIO(body), manifest, frames, index)
        self.assertEqual(report["stores"], 2)
        index.seek(0)
        decoded = read_index(index)
        self.assertEqual(len(decoded["stores"]), 2)
        second = [t for t in decoded["stores"].values() if "two" in t["responses"]][0]
        requested = []
        def ranged(start, length):
            requested.append((start, length))
            return frames.getvalue()[start:start+length]
        with patch("raw_capture._decode_verified_store",
                   side_effect=lambda row, sid, batch, body, pages: {"store_uuid": sid, "body": body}):
            doc, excluded = decode_store_task(second, ranged)
        self.assertEqual(doc["body"], b"second store")
        self.assertFalse(excluded)
        self.assertEqual(requested, [tuple(second["responses"]["two"][:2])])

    def test_changed_archive_rejected(self):
        body, manifest = fixture()
        manifest["archive_sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "archive checksum"):
            make_index(io.BytesIO(body), manifest, io.BytesIO(), io.BytesIO())

    def test_range_checks_full_content_range(self):
        class FakeResponse:
            status_code = 206
            headers = {"Content-Range": "bytes 10-13/100"}
            raw = io.BytesIO(b"abcd")
            def __enter__(self): return self
            def __exit__(self,*args): pass
        class FakeSession:
            def get(self, url, headers, timeout, stream):
                self.header = headers
                return FakeResponse()
        session = FakeSession()
        reader = RemoteRange("hub-google/Foodradar-TW","Stage/db/9/20261130191406/evidence.frames.zst", session=session)
        self.assertEqual(reader(10,4),b"abcd")
        self.assertEqual(session.header["Range"],"bytes=10-13")
        with self.assertRaisesRegex(ValueError, "Invalid evidence range"):
            reader(-1,1)


if __name__ == "__main__":
    unittest.main()
