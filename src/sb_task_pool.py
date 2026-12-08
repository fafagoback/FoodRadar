"""Shared GitHub runner crawl pool; legacy HTTP shape is offline-test-only."""
from __future__ import annotations

import datetime
import hashlib
import json
import os
from pathlib import Path
import random
import threading
import time
import uuid
from crawl_queue import initial_state, validate_state, validate_batch_group
from oidc_rpc import OIDCRpcClient
from pool_identity import pool_args

def pool_identity_for_project(repo=None):
    path = Path(repo or Path(__file__).resolve().parents[1]) / "config.json"
    config = json.loads(path.read_text(encoding="utf-8"))
    project = config.get("project", "fr")
    resources = {
        "fr": ("hub-google/FoodRadar", "fr-task-pool", "foodradar:task-pool"),
        "frt": ("hub-google/Foodradar-TW", "frt-task-pool", "foodradar-tw:task-pool"),
    }
    if project not in resources or config["hf_repo_id"] != resources[project][0]:
        raise ValueError("Invalid project/pool configuration")
    _, endpoint, audience = resources[project]
    return "https://pool-test.invalid/" + endpoint, audience


class SupabaseQueue:
    def __init__(self, repo, run_id, attempt=1):
        self.run_id = str(run_id)
        self.attempt = int(attempt)
        endpoint,audience=pool_identity_for_project(repo)
        self.compact_seed_proof=audience=="foodradar-tw:task-pool"
        if os.environ.get("FR_QUEUE_BACKEND") == "runner":
            from runner_pool.runtime import RunnerRpcClient
            self._rpc_client = RunnerRpcClient("crawl", self.run_id, self.attempt)
            self.compact_seed_proof = True
        else:
            self._rpc_client = OIDCRpcClient(
                endpoint,
                audience,
                label="Offline crawl pool",
                timeout=20,
                send_json=False,
            )
        self.lock = self._rpc_client.lock
        self.http = self._rpc_client.http

    @property
    def token(self):
        return self._rpc_client.token

    @token.setter
    def token(self, value):
        self._rpc_client.token = value

    @property
    def token_until(self):
        return self._rpc_client.token_until

    @token_until.setter
    def token_until(self, value):
        self._rpc_client.token_until = value

    @property
    def calls(self):
        return self._rpc_client.calls

    @property
    def rate_limits(self):
        return self._rpc_client.rate_limits

    @property
    def retry_seconds(self):
        return self._rpc_client.retry_seconds

    @property
    def http_seconds(self):
        return self._rpc_client.http_seconds

    def _oidc(self):
        return self._rpc_client.get_token()

    def _rpc(self, op, **args):
        # Exactly one coordinator request at a time per process; retries retain
        # the same request_id and completion fencing tokens.
        return self._rpc_client.post(
            op,
            {**args,**pool_args(self.run_id,self.attempt)},
            sleep_fn=time.sleep,
            rand_fn=random.random,
        )

    @staticmethod
    def _records(stores,sections):
        return ([{"task_key":sid,"token":token} for sid,token in stores.items()]
                + [{"task_key":sid+":section:"+key,"token":token}
                   for sid,keys in sections.items() for key,token in keys.items()])

    @staticmethod
    def _lease(row):
        result = row.get("result") or {}
        out = {"owner":result.get("owner"),"worker":row["worker_id"]-1,
               "token":row["lease_token"].replace("-",""),"attempt":row["retry_count"]}
        expiry = row.get("lease_expires_at")
        if expiry:
            out["expires"] = datetime.datetime.fromisoformat(expiry.replace("Z","+00:00")).timestamp()
        for key in ("artifact_id","batch_name"):
            if key in result:
                out[key] = result[key]
        return out

    def initialize(self,state):
        ids = state["tasks"]
        for i in range(0,len(ids),1000):
            self._rpc("seed",epoch=state["epoch"],source_sha=state["source_sha"],
                      rows=[{"sid":sid,"weight":state.get("weights",{}).get(sid,400)}
                            for sid in ids[i:i+1000]])
        # FRT uses the SQL RPC summary to verify the whole roster and every weight
        # without downloading its 50,000+ mutable task rows.
        if getattr(self,"compact_seed_proof",False):
            self.verify_roster(state["source_sha"],state["epoch"],ids,state["weights"])
            return state
        actual=self.read()
        for key in ("run_id","source_sha","epoch","tasks","weights"):
            if actual[key]!=state[key]:
                raise ValueError("SB task pool initialization mismatch: "+key)
        return actual

    def verify_roster(self, source_sha, epoch, ids, weights=None):
        """Verify the exact store roster without downloading mutable task rows."""
        expected = hashlib.sha256("\n".join(sorted(ids)).encode("utf-8")).hexdigest()
        proof = self._rpc("read", mode="roster_summary_v1", epoch=epoch,
                          source_sha=source_sha)
        if (not isinstance(proof, dict) or proof.get("identity_ok") is not True
                or proof.get("count") != len(ids) or not ids
                or proof.get("digest") != expected):
            raise ValueError("SB task pool roster or run identity mismatch")
        if weights is not None:
            expected_weights=hashlib.sha256("\n".join(f"{sid}:{weights.get(sid,400)}" for sid in sorted(ids)).encode("utf-8")).hexdigest()
            if proof.get("weight_digest")!=expected_weights:
                raise ValueError("SB task pool weight mismatch")
        return {"run_id":self.run_id,"source_sha":source_sha,"epoch":epoch}

    def read(self):
        rows=[]; after=0
        while True:
            page=self._rpc("read",after=after)
            rows.extend(page)
            if len(page)<1000:
                break
            after=page[-1]["id"]
        stores=[r for r in rows if r["task_type"]=="store"]
        if not stores:
            raise ValueError("SB task pool missing or already cleared")
        first=stores[0]["payload"]
        ids=[r["task_key"] for r in stores]
        state=initial_state(self.run_id,first["epoch"],first["source_sha"],ids,
                            {r["task_key"]:r["priority"] for r in stores})
        state["pending"]=[]; state["catalog_groups"]={}; state["terminal_failed"]={}
        def place(target,key,row):
            status=row["status"]
            if status in ("pending","retry"):
                target["pending"].append(key)
            elif status=="failed":
                # Keep compatibility with the legacy queue roster, but explicitly
                # identify terminal store failures for the final quality gate.
                target["pending"].append(key)
                if target is state:
                    target["terminal_failed"][key]={"reason":(row.get("result") or {}).get("reason") or "Task retry budget exhausted","attempt":row["retry_count"]}
            elif status in ("running","local_done","completed"):
                target["leased" if status=="running" else status][key]=self._lease(row)
            else:
                raise ValueError("Unexpected SB task status "+status)
        for row in stores:
            if any(row["payload"][k]!=first[k] for k in ("epoch","source_sha")):
                raise ValueError("Mixed SB run identity")
            place(state,row["task_key"],row)
        for row in sorted((r for r in rows if r["task_type"]=="section"),
                          key=lambda r:(r["payload"]["sid"],tuple(map(int,r["payload"]["key"].split("."))))):
            p=row["payload"]; sid=p["sid"]; key=p["key"]
            if sid not in state["tasks"]:
                raise ValueError("Orphan native category")
            group=state["catalog_groups"].setdefault(sid,{"format":"batch-section-v2",
                "sections":[],"pending":[],"leased":{},"local_done":{},"completed":{},"attempts":{},"partitions":{}})
            if "." in key:
                group["partitions"][key]={"section_uuid":p["section_uuid"],"sub_path":p["sub_path"]}
            else:
                if int(key)!=len(group["sections"]):
                    raise ValueError("Native category roster gap")
                group["sections"].append(p["section_uuid"])
            group["attempts"][key]=row["retry_count"]
            place(group,key,row)
        for sid,group in state["catalog_groups"].items():
            validate_batch_group(sid,group)
        return validate_state(state)

    def has_pending_work(self):
        """Legacy callers use this as a hint, not a completion barrier."""
        return bool(self.control("status").get("pending",0))

    def control(self,operation,**args):
        return self._rpc("control",action=operation,**args)

    def pulse(self,worker,owner,*,local_done=None,outcomes=None):
        args={"worker":worker+1,"owner":owner}
        if local_done:
            args["observed_done"]=[{**r,"success":(outcomes or {}).get(r["task_key"])} for r in self._records(local_done,{})]
        return self.control("pulse",**args)

    def release_store(self,worker,owner,sid,token):
        return self.control("release",worker=worker+1,owner=owner,store_uuid=sid,token=token)

    def retry_store(self,worker,owner,sid,token,reason):
        return self.control("retry",worker=worker+1,owner=owner,store_uuid=sid,token=token,reason=str(reason)[:512])

    def exchange(self,owner,worker,slots,stores,sections):
        records=self._records(stores,sections)
        result=self._rpc("exchange",worker=worker+1,owner=owner,slots=slots,
                         finished=records,request_id=uuid.uuid4().hex)
        if result["finished"]!=len(records):
            raise RuntimeError("SB completion count mismatch")
        jobs=[]
        for row in result["claimed"]:
            p=row["payload"]; lease=self._lease(row)
            if row["task_type"]=="section":
                lease["section_uuid"]=p["section_uuid"]
                lease["sub_path"]=p.get("sub_path",[])
                jobs.append(("section",p["sid"],p["key"],lease))
            elif row["task_type"]=="store":
                jobs.append(("store",p["sid"],None,lease))
            else:
                raise ValueError("Unsupported SB task type")
        if len(jobs)>slots:
            raise ValueError("Claim exceeds available slots")
        return jobs,bool(result["drained"])

    # Whole stores are the only Supabase task unit. Native categories stay local.

    def finalize_batch(self,owner,stores,sections,artifact_id,batch_name):
        records=self._records(stores,sections)
        for i in range(0,len(records),1000):
            chunk=records[i:i+1000]
            if self._rpc("finalize",owner=owner,finished=chunk,artifact_id=artifact_id,
                         batch_name=batch_name)["completed"]!=len(chunk):
                raise RuntimeError("Artifact completion count mismatch")
        return len(stores),sum(map(len,sections.values()))

    def finish_batch(self,owner,records,artifact_id,batch_name):
        return self.finalize_batch(owner,records,{},artifact_id,batch_name)[0]

    def finish_section_batch(self,owner,records,artifact_id,batch_name):
        return self.finalize_batch(owner,{},records,artifact_id,batch_name)[1]

    def reset_terminated_wave(self):
        return self._rpc("reset")["reset"]

    def cleanup(self):
        return self._rpc("cleanup")["deleted"]

    def purge(self):
        return self._rpc("purge")["deleted"]

    def metrics(self):
        return {"rpc_calls":self.calls,"http_429":self.rate_limits,
                "retry_seconds":round(self.retry_seconds,2),
                "http_seconds":round(self.http_seconds,2)}
