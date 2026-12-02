import hashlib
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from download_db_artifacts import FILES, extract_verified, transient, backoff, list_artifacts, Gate


class DownloadTests(unittest.TestCase):
    def test_extract_and_digest_and_identity(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            path = root / "a.zip"
            name = "frt-db-output-123-01-r123-a1-w0-b0001"
            with zipfile.ZipFile(path, "w") as out:
                for f in FILES:
                    out.writestr(f, json.dumps({"artifact": name}) if f == "finalize.json" else b"data")
            artifact = {"name": name, "id": 42, "digest": "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()}
            target = root / "out"
            target.mkdir()
            extract_verified(path, target, artifact)
            self.assertEqual((target / ".download-id").read_text(), "42")
            with self.assertRaisesRegex(ValueError, "SHA256"):
                extract_verified(path, target, {**artifact, "digest": "sha256:bad"})
            with self.assertRaisesRegex(ValueError, "identity"):
                extract_verified(path, target, {**artifact, "name": "frt-db-output-other"})

    def test_reject_unexpected_zip_member(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            path = root / "bad.zip"
            with zipfile.ZipFile(path, "w") as out:
                out.writestr("../unsafe", "bad")
            with self.assertRaisesRegex(ValueError, "members"):
                extract_verified(path, root, {"id": 1, "name": "frt-db-output-a"})

    def test_secondary_rate_limit(self):
        response = Mock(status_code=403, headers={"Retry-After": "17"}, text="secondary rate limit")
        self.assertTrue(transient(response))
        self.assertEqual(backoff(response, 0), 17)
        response = Mock(status_code=403, headers={}, text="permission denied")
        self.assertFalse(transient(response))

    def test_paginated_listing(self):
        session = Mock()
        a = [{"name": f"frt-db-output-{i}", "id": i, "expired": False} for i in range(101)]
        responses = []
        for rows in (a[:100], a[100:]):
            response = Mock(status_code=200)
            response.json.return_value = {"artifacts": rows}
            response.__enter__ = Mock(return_value=response)
            response.__exit__ = Mock(return_value=False)
            responses.append(response)
        session.get.side_effect = responses
        self.assertEqual(len(list_artifacts(session, "owner/repo", "1", Gate(0), "test")), 101)
        self.assertEqual(session.get.call_count, 2)


if __name__ == "__main__":
    unittest.main()
