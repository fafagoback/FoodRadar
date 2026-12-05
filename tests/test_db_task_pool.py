"""Offline regression tests for the signed second-stage work-pool client."""
import json
import os
import sys
import uuid
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from db_task_pool import DBTaskPool, AUDIENCE
from oidc_rpc import RPCTransientError


class Reply:
    def __init__(self, data, status=200):
        self.data = data
        self.status_code = status
        self.headers = {}
    def json(self):
        return self.data


class FakeSession:
    def __init__(self, replies):
        self.replies=list(replies)
        self.calls=[]
    def post(self, endpoint, **kwargs):
        self.calls.append((endpoint,kwargs))
        return self.replies.pop(0)


class PoolTests(unittest.TestCase):
    def test_seed_uses_verified_crawl_source(self):
        session=FakeSession([
            Reply({"source_stores":1741,"page_rows":1000,"inserted":1000,
                   "next_id":1000,"done":False}),
            Reply({"source_stores":None,"page_rows":741,"inserted":741,
                   "next_id":1741,"done":True})])
        pool=DBTaskPool(session)
        pool._token_value="signed"
        pool._token_valid_until=float("inf")
        result=pool.seed_from_crawl("45886126553")
        self.assertEqual(result["inserted"],1741)
        self.assertEqual(result["pages"],2)
        self.assertEqual(session.calls[1][1]["json"]["args"]["after_id"],1000)
        req=session.calls[0][1]
        self.assertEqual(req["json"]["op"],"seed_from_crawl")
        self.assertEqual(req["json"]["args"]["source_attempt"],1)
        self.assertEqual(req["headers"]["X-FR-Workflow-Token"],"signed")

    def test_claim_is_one_store_only(self):
        session=FakeSession([Reply({"claimed":{"store_uuid":"a","source":{"artifact":"one"}},"drained":False})])
        pool=DBTaskPool(session)
        pool._token_value="signed"
        pool._token_valid_until=float("inf")
        result=pool.claim(4,"one")
        self.assertEqual(result["claimed"]["store_uuid"],"a")
        args=session.calls[0][1]["json"]["args"]
        self.assertEqual(args["worker"],4)
        self.assertEqual(args["preferred_artifact"],"one")
        self.assertEqual(str(uuid.UUID(args["request_id"])),args["request_id"])

    def test_finalize_requires_real_artifact_reference(self):
        pool=DBTaskPool(FakeSession([]))
        with self.assertRaises(ValueError):
            pool.finish(1,"store","token","")

    def test_results_are_paged_without_skipping_or_duplicating(self):
        first=[{"id":i,"store_uuid":str(i)} for i in range(1,1001)]
        second=[{"id":1001,"store_uuid":"1001"}]
        session=FakeSession([Reply(first),Reply(second)])
        pool=DBTaskPool(session)
        pool._token_value="signed"
        pool._token_valid_until=float("inf")
        rows=list(pool.results())
        self.assertEqual(len(rows),1001)
        self.assertEqual(session.calls[1][1]["json"]["args"]["after_id"],1000)

    def test_finalize_uses_1000_rows_per_transaction(self):
        rows=[{"store_uuid":str(i),"token":str(i),"sha256":"sha"}
              for i in range(2223)]
        session=FakeSession([
            Reply({"completed":1000}), Reply({"completed":1000}),
            Reply({"completed":223})])
        pool=DBTaskPool(session)
        pool._token_value="signed"
        pool._token_valid_until=float("inf")
        self.assertEqual(pool.finalize_batch(1,"db-worker-artifact",rows),2223)
        self.assertEqual(len(session.calls),3)
        self.assertEqual([len(call[1]["json"]["args"]["rows"])
                          for call in session.calls],[1000,1000,223])
        self.assertTrue(all(call[1]["json"]["op"]=="finalize_batch"
                            for call in session.calls))

    def test_stopped_run_resume_reuses_strictly_scoped_operations(self):
        pool=DBTaskPool(FakeSession([]))
        with patch.dict(os.environ, {"FR_DB_RESUME_RUN":"46377612279"}):
            with patch.object(pool._rpc_client,"post",return_value={"completed":1}) as post:
                pool.command("finalize_batch",worker=1,rows=[])
                self.assertEqual(post.call_args.args[1]["resume_target_run_id"],"46377612279")
                pool.command("status")
                self.assertEqual(post.call_args.args[1]["resume_target_run_id"],"46377612279")
                pool.command("results",after_id=0)
                self.assertEqual(post.call_args.args[1]["resume_target_run_id"],"46377612279")
                pool.command("claim",worker=1,request_id=str(uuid.uuid4()))
                self.assertEqual(post.call_args.args[1]["resume_target_run_id"],"46377612279")
                pool.command("requeue")
                self.assertEqual(post.call_args.args[1]["resume_target_run_id"],"46377612279")
                pool.command("seed_from_crawl",source_run_id="46377612279")
                self.assertNotIn("resume_target_run_id",post.call_args.args[1])

    def test_declared_oidc_audience_is_distinct_from_crawler(self):
        self.assertEqual(AUDIENCE,"foodradar:db-pool")

    def test_transient_error_reports_http_and_pg_code(self):
        pool=DBTaskPool(FakeSession([Reply({"code":"57014"},503) for _ in range(5)]))
        pool._token_value="signed"
        pool._token_valid_until=float("inf")
        with patch("db_task_pool.time.sleep",return_value=None):
            with self.assertRaisesRegex(RPCTransientError,r"HTTP 503, error=57014"):
                pool.pulse(1)


if __name__ == "__main__":
    unittest.main()
