import hashlib
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from sb_task_pool import SupabaseQueue


class ReusablePoolTransportTests(unittest.TestCase):
    def test_legacy_transport_cannot_access_a_real_service(self):
        from oidc_rpc import OIDCRpcClient, OfflinePoolSession
        from db_task_pool import DBTaskPool
        q = SupabaseQueue(None, "123")
        d = DBTaskPool()
        for client in (q._rpc_client, d._rpc_client):
            self.assertTrue(client.endpoint.startswith("https://pool-test.invalid/"))
            self.assertIsInstance(client.http, OfflinePoolSession)
            with self.assertRaisesRegex(RuntimeError, "舊工作池已停用"):
                client.http.post(client.endpoint)
        with self.assertRaisesRegex(RuntimeError, "禁止使用遠端舊工作池"):
            OIDCRpcClient("https://example.com/functions/v1/pool", "test", label="test")

    def test_roster_proof_uses_one_small_request_and_fails_closed(self):
        q = SupabaseQueue(None, "123")
        ids = ["b", "a"]
        digest = hashlib.sha256(b"a\nb").hexdigest()
        good = {"identity_ok": True, "count": 2, "digest": digest}
        with patch.object(q, "_rpc", return_value=good) as rpc:
            self.assertEqual(q.verify_roster("source", "epoch", ids),
                             {"run_id":"123","source_sha":"source","epoch":"epoch"})
            rpc.assert_called_once_with("read", mode="roster_summary_v1",
                                        epoch="epoch", source_sha="source")
        for bad in ([], {}, dict(good, identity_ok=False),
                    dict(good, count=1), dict(good, digest="wrong")):
            with patch.object(q, "_rpc", return_value=bad):
                with self.assertRaisesRegex(ValueError, "roster or run identity mismatch"):
                    q.verify_roster("source", "epoch", ids)

    def test_compact_seed_verifies_weights_without_full_read(self):
        q=SupabaseQueue(None,"123")
        q.compact_seed_proof=True
        state={"run_id":"123","source_sha":"source","epoch":"epoch","tasks":["a","b"],"weights":{"a":100,"b":400}}
        proof={"identity_ok":True,"count":2,"digest":hashlib.sha256(b"a\nb").hexdigest(),"weight_digest":hashlib.sha256(b"a:100\nb:400").hexdigest()}
        with patch.object(q,"_rpc",side_effect=[{"inserted":2},proof]), patch.object(q,"read") as full_read:
            self.assertEqual(q.initialize(state),state)
            full_read.assert_not_called()
        with patch.object(q,"_rpc",return_value=dict(proof,weight_digest="bad")):
            with self.assertRaisesRegex(ValueError,"weight mismatch"):
                q.verify_roster("source","epoch",state["tasks"],state["weights"])

    def test_requests_share_one_session_and_measure_actual_http_time(self):
        q = SupabaseQueue(None, "123")
        q.token = "test-token"
        q.token_until = time.monotonic() + 1000
        ok = Mock(status_code=200)
        ok.json.return_value = {"ok": True}
        q.http.post = Mock(return_value=ok)
        self.assertEqual(q._rpc("read", after=0), {"ok": True})
        self.assertEqual(q._rpc("read", after=100), {"ok": True})
        self.assertEqual(q.http.post.call_count, 2)
        self.assertEqual(q.metrics()["rpc_calls"], 2)
        self.assertIn("http_seconds", q.metrics())

    def test_429_retries_do_not_change_request_identity(self):
        q = SupabaseQueue(None, "123")
        q.token = "test-token"
        q.token_until = time.monotonic() + 1000
        throttle = Mock(status_code=429, headers={"Retry-After": "0"})
        success = Mock(status_code=200)
        success.json.return_value = {"finished": 0, "claimed": [], "drained": False}
        q.http.post = Mock(side_effect=[throttle, success])
        with patch("sb_task_pool.time.sleep"), patch("sb_task_pool.random.random",return_value=0):
            result = q._rpc("exchange", worker=1, owner="x", slots=4,
                            finished=[], request_id="fixed")
        self.assertEqual(result["claimed"], [])
        self.assertEqual(q.metrics()["http_429"], 1)
        calls = q.http.post.call_args_list
        self.assertEqual(calls[0].kwargs["data"], calls[1].kwargs["data"])
        self.assertEqual(q.metrics()["rpc_calls"], 2)

    def test_403_refreshes_oidc_and_retries_without_throttling(self):
        q = SupabaseQueue(None, "123")
        q.token = "stale-token"
        q.token_until = time.monotonic() + 1000
        forbidden = Mock(status_code=403, headers={})
        success = Mock(status_code=200, headers={})
        success.json.return_value = {"finished": 0, "claimed": [], "drained": True}
        q.http.post = Mock(side_effect=[forbidden, success])
        with patch("oidc_rpc.fetch_oidc_token", return_value="fresh-token") as fresh, \
             patch("sb_task_pool.time.sleep"), \
             patch("sb_task_pool.random.random", return_value=0):
            result = q._rpc("exchange", worker=1, owner="x", slots=0,
                            finished=[], request_id="fixed")
        self.assertTrue(result["drained"])
        self.assertEqual(fresh.call_count, 1)
        self.assertEqual(q.http.post.call_count, 2)
        calls = q.http.post.call_args_list
        self.assertEqual(calls[0].kwargs["headers"]["X-FR-Workflow-Token"], "stale-token")
        self.assertEqual(calls[1].kwargs["headers"]["X-FR-Workflow-Token"], "fresh-token")
        self.assertEqual(calls[0].kwargs["data"], calls[1].kwargs["data"])
        self.assertEqual(q.metrics()["http_429"], 0)

    def test_persistent_403_is_not_misclassified_as_rate_limit(self):
        q = SupabaseQueue(None, "123")
        q.token = "stale-token"
        q.token_until = time.monotonic() + 1000
        q.http.post = Mock(return_value=Mock(status_code=403, headers={}))
        with patch("oidc_rpc.fetch_oidc_token", return_value="fresh-token") as fresh, \
             patch("sb_task_pool.time.sleep"), \
             patch("sb_task_pool.random.random", return_value=0):
            with self.assertRaisesRegex(RuntimeError, "HTTP 403 after 5 fresh OIDC attempts"):
                q._rpc("exchange", worker=1, owner="x", slots=0,
                       finished=[], request_id="fixed")
        self.assertEqual(q.http.post.call_count, 5)
        self.assertEqual(fresh.call_count, 4)
        self.assertEqual(q.metrics()["http_429"], 0)


if __name__ == "__main__":
    unittest.main()
