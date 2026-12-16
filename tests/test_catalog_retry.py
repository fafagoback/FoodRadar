"""Mocked regression for FRT transient native catalog errors (no network)."""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from catalog_complete import capture_catalog

class Response:
    status_code = 200
    headers = {}
    def __init__(self, body):
        self.body = body
    def json(self):
        return self.body

class NativeCatalogRetry(unittest.TestCase):
    def capture(self, code, persistent=False):
        calls, paths = [], []
        class Session:
            def post(self, url, json, headers, timeout):
                offset = json["pagingInfo"]["offset"]
                calls.append(offset)
                if offset == 1000 and (persistent or calls.count(1000) == 1):
                    return Response({"status": "failure", "data": {"code": code}})
                return Response({"status": "success", "data": {
                    "catalog": None if offset == 1000 else [{"payload": {
                        "standardItemsPayload": {"catalogItems": [{"uuid": "a"}]}}}],
                    "pagingInfo": {"hasMore": False, "offset": None}}})
        def save(root, path, response):
            self.assertNotIn(path, paths)
            paths.append(path)
        with tempfile.TemporaryDirectory() as tmp, patch("catalog_complete.global_limiter.wait"), patch("catalog_complete.global_limiter.record_success"), patch("catalog_complete.time.sleep"), patch.dict("os.environ", {"FOODRADAR_CATALOG_429_RETRIES": "5"}):
            if persistent:
                with self.assertRaises(Exception):
                    capture_catalog(Session(), "store", {"aisles": {}}, Path(tmp), {}, save, probe_first=True)
                self.assertEqual(calls, [1000, 1000, 1000])
            else:
                result = capture_catalog(Session(), "store", {"aisles": {}}, Path(tmp), {}, save, probe_first=True)
                self.assertTrue(result["catalog_complete"])
                self.assertEqual(result["catalog_unique_skus"], 1)
                self.assertEqual(calls, [1000, 1000, 0])
    def test_transient_native_gateway_errors(self):
        for code in (502, "503"):
            with self.subTest(code=code):
                self.capture(code)
    def test_persistent_native_gateway_errors_fail_closed(self):
        for code in (502, "503"):
            with self.subTest(code=code):
                self.capture(code, persistent=True)

if __name__ == "__main__":
    unittest.main()
