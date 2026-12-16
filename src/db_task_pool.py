"""Second-stage, store-only DB task pool. Separate from the UE crawler pool.

Production uses the shared GitHub runner pool. The old HTTP shape is retained
only for isolated transport tests; it has no real service endpoint.
"""
from __future__ import annotations

import json
import os
import random
import time
import uuid

from oidc_rpc import OIDCRpcClient
from pool_identity import identity,pool_args

ENDPOINT = "https://pool-test.invalid/foodradar-db-pool"
AUDIENCE = "foodradar:db-pool"


class DBTaskPool:
    def __init__(self, session=None, plan=None):
        self.pool_identity=identity(plan) if os.environ.get("GITHUB_RUN_ID") else None
        if os.environ.get("FR_QUEUE_BACKEND") == "runner":
            from runner_pool.runtime import RunnerRpcClient
            if not self.pool_identity:raise ValueError("Runner pool requires immutable run identity")
            self._rpc_client = RunnerRpcClient("db", *self.pool_identity)
        else:
            self._rpc_client = OIDCRpcClient(
                ENDPOINT,
                AUDIENCE,
                label="DB task pool",
                session=session,
                timeout=25,
                send_json=True,
            )
        self.http = self._rpc_client.http

    @property
    def _token_value(self):
        return self._rpc_client.token

    @_token_value.setter
    def _token_value(self, value):
        self._rpc_client.token = value

    @property
    def _token_valid_until(self):
        return self._rpc_client.token_until

    @_token_valid_until.setter
    def _token_valid_until(self, value):
        self._rpc_client.token_until = value

    def _token(self):
        return self._rpc_client.get_token()

    def command(self, operation, **args):
        # Reconcile artifact-backed outputs of one stopped historical FRT run.
        # Claim, requeue and seed never accept a historical run override.
        old_run = os.environ.get("FR_DB_RESUME_RUN", "")
        if old_run and operation in ("finalize_batch", "status", "results", "requeue", "claim", "fail"):
            if not old_run.isdecimal():
                raise ValueError("Resume source run must be numeric")
            args["resume_target_run_id"] = old_run
        if self.pool_identity and not old_run:
            args.update(pool_args(*self.pool_identity))
        return self._rpc_client.post(
            operation,
            args,
            sleep_fn=time.sleep,
            rand_fn=random.random,
        )

    def requeue(self):
        """Only after all worker jobs stopped: recover uncommitted store leases."""
        return self.command("requeue")

    def purge(self):
        """00 only: refuse to clear any pool containing live leases."""
        return self.command("purge")

    def seed_from_crawl(self, source_run_id, source_attempt=1):
        """00: cursor-page verified stores without downloading a single menu.

        Each database transaction is bounded, but there is no cap on stores.
        Repeating a page after a timeout is safe (unique run/store key).
        """
        cursor = 0
        counted = 0
        expected = None
        pages = 0
        while True:
            row = self.command("seed_from_crawl",
                               source_run_id=str(source_run_id),
                               source_attempt=int(source_attempt),
                               after_id=cursor)
            page_count = int(row["page_rows"])
            next_cursor = int(row["next_id"])
            if page_count < 0 or (page_count and next_cursor <= cursor):
                raise RuntimeError("Nonmonotonic database seed cursor")
            if expected is None:
                expected = int(row["source_stores"])
                if expected <= 0:
                    raise RuntimeError("Empty verified crawler source")
            counted += page_count
            pages += 1
            if counted > expected:
                raise RuntimeError("DB task source count exceeded verified crawl")
            cursor = next_cursor
            if row["done"]:
                if counted != expected:
                    raise RuntimeError("DB task source roster stopped early")
                result = {"source_stores":expected,"inserted":counted,"pages":pages}
                print("FOODRADAR_DB_POOL_SEEDED="+json.dumps(result),flush=True)
                return result

    def claim(self, worker, preferred_artifact=""):
        """Claim one unowned store. Claim remains owned until completion or run recovery."""
        return self.command("claim", worker=int(worker),
                            preferred_artifact=preferred_artifact,
                            request_id=str(uuid.uuid4()))

    def local_done(self, worker, store_uuid, token):
        return self.command("local_done", worker=int(worker),
                            store_uuid=store_uuid, token=token)

    def finish(self, worker, store_uuid, token, artifact, **result):
        if not artifact:
            raise ValueError("Durable artifact reference is required")
        return self.command("finish", worker=int(worker), store_uuid=store_uuid,
                            token=token, result={"artifact": artifact, **result})

    def fail(self, worker, store_uuid, token, reason):
        return self.command("fail", worker=int(worker), store_uuid=store_uuid,
                            token=token, result={"reason": str(reason)[:512]})


    def finalize_batch(self, worker, artifact, rows):
        """Mark only artifact-backed stores complete, using fenced batch writes."""
        if not artifact:
            raise ValueError("Durable worker artifact is required")
        total = 0
        # Bound each SQL transaction; the 1000-store Artifact itself stays unchanged.
        # A retry of the same chunk is idempotent under the existing fencing checks.
        batch_size = 200
        for offset in range(0, len(rows), batch_size):
            batch = rows[offset:offset + batch_size]
            outcome = self.command("finalize_batch", worker=int(worker),
                                   artifact=artifact, rows=batch)
            if outcome["completed"] != len(batch):
                raise RuntimeError("Incomplete DB task batch finalization")
            total += len(batch)
        return total

    def status(self):
        return self.command("status")

    def pulse(self,worker,*,local_done=None):
        args={"action":"pulse","worker":int(worker)}
        if local_done:
            args["observed_done"]=[{"task_key":l["sid"],"token":l["lease_token"],"success":True} for l in local_done]
        return self.command("control",**args)

    def claim_available(self,worker,slots):
        """One RPC for currently idle slots, each lease still covers exactly one store."""
        return self.command("exchange",worker=int(worker),slots=slots,finished=[],request_id=str(uuid.uuid4()))["claimed"]

    def retry_store(self,worker,store_uuid,token,reason):
        return self.command("control",action="retry",worker=int(worker),store_uuid=store_uuid,token=token,reason=str(reason)[:512])

    def artifact_digests(self):
        return self.command("results", mode="artifact_digest_v1")

    def results(self):
        after_id = 0
        while True:
            page = self.command("results", after_id=after_id)
            if not isinstance(page, list):
                raise ValueError("Invalid result page")
            for row in page:
                if row["id"] <= after_id:
                    raise ValueError("Nonmonotonic DB pool result page")
                after_id = row["id"]
                yield row
            if len(page) < 1000:
                break
