import hashlib
import io
import sys
import tarfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "src/fr_db")]

from raw_store_input import decode_store_task, route_archive

SIDS = ["ffffffff-ffff-4fff-8fff-ffffffffffff", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"]


def fixture():
    bodies = {"one": b"first store", "two": b"second store", "feed": b"census evidence"}
    source = io.BytesIO()
    with tarfile.open(fileobj=source, mode="w:gz") as archive:
        for name, body in bodies.items():
            member = tarfile.TarInfo(name)
            member.size = len(body)
            archive.addfile(member, io.BytesIO(body))
    manifest = {
        "complete": True, "batch_id": "20261125133219",
        "archive_sha256": hashlib.sha256(source.getvalue()).hexdigest(),
        "responses": {name: hashlib.sha256(body).hexdigest() for name, body in bodies.items()},
        "stores": [{"store_uuid": sid, "store_url": "https://www.ubereats.com/tw/store/example/" + sid,
                    "success": True, "response_path": name} for sid, name in zip(SIDS, ("one", "two"))],
    }
    return source.getvalue(), manifest


class RawStoreInputTests(unittest.TestCase):
    def test_worker_reads_only_its_store(self):
        compressed, manifest = fixture()
        output = io.BytesIO()
        tasks = route_archive(io.BytesIO(compressed), manifest, output)
        reads = []

        def read_range(offset, size):
            reads.append((offset, size))
            output.seek(offset)
            return output.read(size)

        task = next(task for task in tasks.values() if "two" in task["responses"])
        with patch("raw_capture._decode_verified_store", side_effect=lambda row, sid, batch, body, pages: {
            "store_uuid": sid, "captured_at": batch, "body": body,
        }):
            document, excluded = decode_store_task(task, read_range)
        self.assertFalse(excluded)
        self.assertEqual(document["body"], b"second store")
        self.assertEqual(reads, [tuple(task["responses"]["two"][:2])])

    def test_unreferenced_feed_checksum_is_still_checked(self):
        compressed, manifest = fixture()
        manifest["responses"]["feed"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "member checksum"):
            route_archive(io.BytesIO(compressed), manifest, io.BytesIO())
