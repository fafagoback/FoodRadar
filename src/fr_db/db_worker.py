"""FRT DB working machines 01-15: verified per-store Raw -> FR prices/ABA.

All prices, offers, lifecycle, and historical state are computed here, never
inside DB 16. Supabase leases one store UUID (all its products) at a time.
"""
from __future__ import annotations
import argparse
import contextlib
import hashlib
import io
import json
import os
try:
    import resource
except ImportError:
    resource = None
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "src/fr_db")]
import zstandard as zstd
from db_task_pool import DBTaskPool
from db_store_result import compute_store
from dynamic_input import load_inputs,StoreInput
from datetime import datetime
from price_observation import price_observation_valid, menu_catalog_valid
from state_pack import load_shop,encode_shop
from raw_store_input import decode_store_task


def compute_task(store_id,batches,indices,readers,prior=None,
                 history_index=None,history_reader=None,retention_at=None,inputs=None):
    snapshots=[]
    coverage={}
    # Decode every selected Raw observation first. Historical bodies are not fetched
    # until the actually claimed store has completed this step.
    for batch in batches:
        entry=indices[batch].get(store_id)
        if entry is None:
            scoped = bool(inputs and getattr(inputs, "plan", {}).get("staged", {}).get(batch, {}).get("scoped"))
            snapshots.append((batch,None,scoped))
            coverage[batch]={}
            continue
        read=inputs.raw(store_id,batch) if inputs else readers[batch]
        doc,excluded=decode_store_task(entry,read)
        if doc is None and not excluded:
            raise ValueError("Verified store has neither document nor quarantine")
        snapshots.append((batch,doc,excluded))
        coverage[batch]={"_task":1,"_observed":int(doc is not None),"_excluded":int(excluded),
                         "_valid":int(bool(doc and price_observation_valid(doc,batch))),
                         "_menu":int(bool(doc and menu_catalog_valid(doc,batch))),
                         "_banner":int(bool(doc and str(doc.get("closedMessage") or "").strip()))}
    old=inputs.history(store_id) if inputs else (
        load_shop(store_id,history_index,history_reader) if history_index is not None else None)
    # Keep the last real offer and observation timestamp when a scope has
    # no new document. Never recalculate discounts as if it had been observed.
    staged = getattr(inputs, "plan", {}).get("staged", {})
    omitted = {b for b, d, excluded in snapshots if excluded and staged.get(b, {}).get("scoped")}
    if (old is not None and retention_at is not None and snapshots
            and len(omitted) == len(snapshots)):
        from db_store_result import retain_shop
        if old[0]["store_uuid"] != store_id:
            raise ValueError("Historical store identity mismatch")
        shop, retention = retain_shop(old, retention_at)
        return {"store_uuid":store_id, "shop":shop, "counts":coverage, "retention":retention}
    if omitted:
        snapshots = [entry for entry in snapshots if entry[0] not in omitted]
    result=compute_store(store_id,snapshots,prior_shop=old,
                         prior_metadata=prior.get("metadata") if prior else None,
                         prior_batches=prior.get("batches",()) if prior else (),
                         retention_at=retention_at)
    for batch,counters in coverage.items():
        result["counts"].setdefault(batch, {}).update(counters)
    return result


def work(index, plan):
    run_id = str(os.environ["GITHUB_RUN_ID"])
    if run_id != plan["source_run_id"]:
        raise RuntimeError("Task plan refers to another GitHub run")
    threads = max(1, min(8, int(os.environ.get("FR_DB_THREADS", os.environ.get("FRT_DB_THREADS", "8")))))
    batches = plan["selected_batches"]
    indices,history_index=load_inputs(plan)
    prior=plan.get("previous")
    inputs=StoreInput(plan,indices,history_index)
    retention_at=datetime.fromisoformat(plan["retention_at"])
    def process(sid):
        return compute_task(sid,batches,indices,{},prior,retention_at=retention_at,inputs=inputs)
    folder = ROOT / "data" / f"frt-db-worker-{index:02d}"
    folder.mkdir(parents=True, exist_ok=False)
    wave = int(os.environ.get("FR_DB_WAVE","0"))
    artifact = f"frt-db-output-{run_id}-{index:02d}" + (f"-w{wave:02d}" if wave else "")
    destination = folder / "stores.jsonl.zst"
    finished, failed = [], []
    total_products = total_quotes = 0
    started = time.monotonic()
    cpu_started = time.process_time()
    idle = 0.0
    pool = DBTaskPool()
    active = {}
    exhausted = False
    with destination.open("wb") as file, (folder/"state.frames.zst").open("wb") as packed, ThreadPoolExecutor(max_workers=threads) as executor:
        with zstd.ZstdCompressor(level=3).stream_writer(file, closefd=False) as stream:
            while True:
                while len(active) < threads:
                    response = pool.claim(index, "")
                    claim = response.get("claimed")
                    if claim is None:
                        if "ready" not in response:
                            raise RuntimeError("Supabase claim has no ready count")
                        exhausted = int(response["ready"]) == 0
                        break
                    if claim["source"].get("source_run_id") != run_id:
                        raise RuntimeError("Store task belongs to another verified Raw run")
                    sid = claim["store_uuid"]
                    if sid not in plan["weights"]:
                        raise RuntimeError("Claim outside verified roster")
                    active[executor.submit(process,sid)] = claim
                if not active:
                    if exhausted:
                        break
                    idle_start = time.monotonic()
                    time.sleep(1)
                    idle += time.monotonic() - idle_start
                    continue
                done, _ = wait(active, return_when=FIRST_COMPLETED)
                for future in done:
                    claim = active.pop(future)
                    sid = claim["store_uuid"]
                    try:
                        result = future.result()
                        if result["store_uuid"] != sid or (
                            result["shop"] and result["shop"][0]["store_uuid"] != sid
                        ):
                            raise ValueError("Cross-store task output")
                        shop=result.pop("shop")
                        if shop:
                            total_products+=len(shop[1])
                            total_quotes+=len(shop[2])
                            data,frame=encode_shop(sid,shop)
                            result["frame"]=[packed.tell(),len(frame),hashlib.sha256(data).hexdigest(),hashlib.sha256(frame).hexdigest()]
                            packed.write(frame)
                        else:
                            result["frame"]=None
                        payload = (json.dumps(result, ensure_ascii=False,
                                              separators=(",", ":")) + "\n").encode("utf-8")
                        stream.write(payload)
                        finished.append({"store_uuid":sid, "token":claim["lease_token"],
                                         "sha256":hashlib.sha256(payload).hexdigest()})

                    except Exception as exc:
                        reason = type(exc).__name__ + ": " + str(exc)[:160]
                        # Keep the fenced lease uncommitted; common recovery requeues it after all workers exit.
                        failed.append({"store_uuid":sid, "reason":reason})
                        print("FRT_DB_STORE_FAILED="+json.dumps({
                            "worker":index,"store_uuid":sid,"reason":reason},ensure_ascii=False),flush=True)
                    if len(finished) and len(finished) % 250 == 0:
                        print("FRT_DB_WORKER_PROGRESS="+json.dumps({
                            "worker":index, "stores":len(finished),"products":total_products,
                            "history_prices":total_quotes,"failed":len(failed),
                            "elapsed_seconds":round(time.monotonic()-started,2)}),flush=True)
    metrics = {
        "worker":index,"stores":len(finished),"products":total_products,
        "history_prices":total_quotes,"failed_tasks":len(failed),"threads":threads,
        "run_seconds":round(time.monotonic()-started,3),"idle_seconds":round(idle,3),
        "cpu_seconds":round(time.process_time()-cpu_started,3),
        "peak_memory_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,1) if resource else 0.0,
        "available_disk_gib":round(shutil.disk_usage(folder).free/(1024**3),2),
    }
    report = {"worker":index,"artifact":artifact,"source_run_id":run_id,
              "stores":finished,"failed":failed,"metrics":metrics}
    (folder / "finalize.json").write_text(json.dumps(report,ensure_ascii=False),encoding="utf-8")
    print("FRT_DB_WORKER_RESULT="+json.dumps(metrics,ensure_ascii=False),flush=True)


def finalize(index):
    folder = ROOT / "data" / f"frt-db-worker-{index:02d}"
    record = json.loads((folder/"finalize.json").read_text(encoding="utf-8"))
    if record["worker"] != index or record["source_run_id"] != os.environ["GITHUB_RUN_ID"]:
        raise ValueError("Invalid worker identity at artifact finalization")
    rows = record["stores"]
    completed = DBTaskPool().finalize_batch(index,record["artifact"],rows)
    if completed != len(rows):
        raise RuntimeError("Supabase did not confirm all uploaded per-store results")
    print("FRT_DB_STORE_ARTIFACT_FINALIZED="+json.dumps({
        "worker":index,"stores":completed,"failed_tasks":len(record["failed"])}),flush=True)


if __name__ == "__main__":
    p=argparse.ArgumentParser()
    p.add_argument("action",choices=["worker","finalize","live"])
    p.add_argument("--index",type=int,required=True)
    p.add_argument("--plan",type=Path,default=ROOT/"data/frt-db-plan.json")
    a=p.parse_args()
    if not 1 <= a.index <= 15:
        raise ValueError("Only DB working machines 01 to 15 exist")
    if a.action == "finalize":
        finalize(a.index)
    elif a.action=="live":
        from live_db_worker import run
        run(a.index,json.loads(a.plan.read_text(encoding="utf-8")))
    else:
        work(a.index,json.loads(a.plan.read_text(encoding="utf-8")))
