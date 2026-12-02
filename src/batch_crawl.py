"""All store responses remain local until one final upload per worker."""
from __future__ import annotations
import argparse
import json
import os
import time
import uuid
from collections import Counter, deque
import re
import threading
import shutil
from raw_archive import FramedRawWriter
from raw_io import digest_file
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from worker_threads import MAX_WORKER_THREADS
from crawl_queue import artifact_name
from crawl_transport import TransportPool
from distributed_crawl import ROOT, load_shared_discovery, public_ip
from dynamic_crawl import runtime_queue, shared_identity, verify_queue, body_checksums, validate_task
from menu_core import global_limiter
from raw_capture import fetch_store_raw

def section_refresh_name(section_index, attempt, sequence, status):
    return (f"refresh/native-{section_index}-attempt-{attempt}"
            f"-sequence-{sequence}-status-{status}.body")


def assert_supported_catalog_groups(state):
    """Late-starting worker must join an already active native section pool."""
    if any(group.get("format") != "batch-section-v2"
           for group in state.get("catalog_groups", {}).values()):
        raise ValueError("Unsupported legacy page checkpoint queue")


def should_split_catalog(sections_count, elapsed_ms, native_children=0):
    """Size, not category count, determines whether a store should fan out."""
    return sections_count >= 1 and (elapsed_ms >= 60000 or sections_count >= 40
                                    or native_children >= 8)


def batch_name(state, index, wave):
    return f"fr-worker-{state['epoch']}-{index}-w{wave:02d}"

def raw_response_category(path):
    """Classify immutable responses without fetching anything again."""
    if path.startswith("catalog/"):
        if "-collection-" in path:
            return "catalog_collection_probe"
        return "catalog_page"
    if path.startswith("stores/"):
        if "-metadata-refresh-" in path:
            return "store_metadata_refresh"
        return "store_metadata"
    return "other_raw"


def count_raw_http_responses(paths):
    """Count captured bodies; socket failures may lack a body."""
    counts = Counter()
    for path in paths:
        counts[raw_response_category(path)] += 1
        match = re.search(r"-attempt-(\d+)-status-\d+\.body$", path)
        if match and int(match.group(1)) > 1:
            counts["retry_response"] += 1
    return counts


def capture_worker(config, index, discovery_file, queue=None, root=ROOT,
                   capture=fetch_store_raw):
    started = time.monotonic()
    shared, digest, ids = shared_identity(discovery_file)
    queue = queue or runtime_queue()
    state = queue.read()
    verify_queue(state, shared, digest, ids)
    ids = state["tasks"]
    if state.get("catalog_groups"):
        raise ValueError("Store-only workers cannot consume a legacy split-catalog run")
    base = root / "data" / f"worker-batch-{index}"
    tasks = base / "tasks"
    tasks.mkdir(parents=True, exist_ok=False)
    if shared.get("format") == "foodradar-worker-roster-v1":
        discovered = {s["store_uuid"]: s for s in shared["stores"]}
    else:
        discovered, _, _, owners = load_shared_discovery(discovery_file, config, base, -1)
        if owners is not None:
            raise ValueError("Static ownership is not allowed")
    wave = int(os.getenv("FR_CRAWL_WAVE", "0"))
    owner = f"{index}-{uuid.uuid4().hex}"
    # Fixed maximum, never read from Supabase or a prior run.
    worker_threads = MAX_WORKER_THREADS
    transport = TransportPool()
    active, finished, uncommitted = {}, {}, {}
    reserved = deque()
    section_finished, uncommitted_sections = {}, {}
    claim_seconds, idle_seconds, local_commit_seconds = 0.0, 0.0, 0.0
    last_task_finished = None
    raw_http_counts = Counter()
    raw_http_lock = threading.Lock()
    # Separate bounded compression queue: no extra HTTP concurrency.
    compression_threads = max(1, min(4, int(os.getenv("FR_RAW_COMPRESSION_THREADS", "2")), os.cpu_count() or 1))
    compression_slots = threading.BoundedSemaphore(2 * compression_threads)
    compressor = ThreadPoolExecutor(max_workers=compression_threads)
    compression_jobs = []
    compression_lock = threading.Lock()
    compression_seconds = 0.0
    compression_wait_seconds = 0.0
    framed = FramedRawWriter(base / "worker.frames.zst")

    def compress_store(sid, folder, doc):
        nonlocal compression_seconds
        began=time.monotonic()
        claimed = doc["responses"]
        ordered = sorted(claimed, key=lambda k: (k != doc["store"].get("response_path"), k))
        members = ((rel, (folder / "raw" / rel).read_bytes(), claimed[rel]) for rel in ordered)
        framed.add_store_group(sid, members)
        with framed._lock:
            framed._fp.flush()
        # Source is removed only after the compressed bytes and index are recorded.
        shutil.rmtree(folder / "raw")
        with compression_lock:
            compression_seconds += time.monotonic()-began

    def one(kind, sid, key, lease):
        nonlocal compression_wait_seconds
        if kind != "store" or key is not None:
            raise ValueError("Only whole-store tasks are accepted")
        item = discovered[sid]
        folder = tasks / artifact_name(state, sid, lease)
        raw = folder / "raw"
        raw.mkdir(parents=True)
        t = time.monotonic()
        # No catalog_runner, promote_store or defer_children: all menu pages
        # and native subcategories are processed locally by this worker.
        result = capture(item, raw, session_factory=transport.session)
        if result.get("catalog_deferred") or result.get("catalog_deferred_children"):
            raise ValueError("Whole-store capture must not defer categories")
        result["crawl_elapsed_ms"] = max(1, round((time.monotonic()-t)*1000))
        checks = body_checksums(raw)
        result["crawl_api_requests"] = len(checks)
        with raw_http_lock:
            raw_http_counts.update(count_raw_http_responses(checks))
        doc = {"run_id":state["run_id"], "source_sha":state["source_sha"],
               "epoch":state["epoch"], "store_uuid":sid, "token":lease["token"],
               "worker":index, "store":result, "responses":checks}
        (folder / "task.json").write_text(json.dumps(doc, ensure_ascii=False), encoding="utf8")
        validate_task(folder, state, sid, lease)
        began=time.monotonic()
        compression_slots.acquire()
        with compression_lock:
            compression_wait_seconds += time.monotonic()-began
        try:
            job = compressor.submit(compress_store, sid, folder, doc)
        except BaseException:
            compression_slots.release()
            raise
        job.add_done_callback(lambda _: compression_slots.release())
        with compression_lock:
            compression_jobs.append(job)
        return kind, sid, key, lease["token"]

    if not hasattr(queue, "exchange"):
        raise ValueError("Worker requires an exchange-capable queue")
    try:
        # Keep active HTTP work running while a single coordinator returns
        # completed leases and immediately claims exactly the free slots.
        pending_exchange=None
        pending_ack_stores, pending_ack_sections = {}, {}
        queue_failures = 0
        queue_failure_started = None
        last_exchange=0.0
        next_probe=0.0
        empty_delay=0.6
        drained=False
        with ThreadPoolExecutor(max_workers=worker_threads) as pool, ThreadPoolExecutor(max_workers=1) as coordinator:
            while True:
                now=time.monotonic()
                snap=global_limiter.snapshot()
                if pending_exchange is not None and pending_exchange.done():
                    try:
                        jobs,drained,elapsed=pending_exchange.result()
                    except RuntimeError as error:
                        message = str(error)
                        if not (message.startswith("SB pool exchange")
                                and any(reason in message for reason in
                                        ("HTTP 401", "HTTP 403", "exhausted retries"))):
                            raise
                        # Do not lose unacknowledged completions on an
                        # intermittent SB authentication/transport failure.
                        pending_exchange=None
                        queue_failures+=1
                        if queue_failure_started is None:
                            queue_failure_started=now
                        delay=min(30, 2 ** min(queue_failures, 5))
                        next_probe=now+delay
                        print("FOODRADAR_SB_EXCHANGE_RETRY=" + json.dumps({
                            "worker":index, "attempt":queue_failures,
                            "retry_seconds":delay, "error":message,
                            "unacknowledged_stores":len(uncommitted),
                        }),flush=True)
                        if now-queue_failure_started >= 180:
                            raise RuntimeError(
                                "SB exchange unavailable for 180 seconds; "
                                "local completed tasks preserved for recovery"
                            ) from error
                    else:
                        claim_seconds+=elapsed
                        pending_exchange=None
                        for sid,token in pending_ack_stores.items():
                            if uncommitted.get(sid)==token:
                                del uncommitted[sid]
                        for sid,keys in pending_ack_sections.items():
                            for key,token in keys.items():
                                if uncommitted_sections.get(sid,{}).get(key)==token:
                                    del uncommitted_sections[sid][key]
                            if not uncommitted_sections.get(sid):
                                uncommitted_sections.pop(sid,None)
                        pending_ack_stores, pending_ack_sections = {}, {}
                        queue_failures=0
                        queue_failure_started=None
                        reserved.extend(jobs)
                        if any(kind!="store" or key is not None for kind,sid,key,lease in jobs):
                            raise ValueError("Store-only worker received invalid work")
                        if jobs:
                            empty_delay=0.6
                            next_probe=now
                        else:
                            next_probe=now+empty_delay
                            empty_delay=min(2.5,empty_delay*1.4)
                if snap["cooldown_remaining_seconds"]<=0:
                    while reserved and len(active) < worker_threads:
                        kind,sid,key,lease=reserved.popleft()
                        active[pool.submit(one,kind,sid,key,lease)]=(kind,sid,key)
                if not active and not reserved and not uncommitted and not uncommitted_sections and pending_exchange is None:
                    if drained:
                        break
                    # No new stores remain: finalize this worker independently.
                    # The run-level recovery stage reclaims any unfinished leases.
                    if now < next_probe and hasattr(queue, 'has_pending_work') and not queue.has_pending_work():
                        break
                # Report completed stores and refill every available slot independently.
                # Each row is an independent whole-store lease. Fill every free
                # slot in one atomic RPC; never reserve beyond live capacity.
                free=max(0, worker_threads-len(active)-len(reserved))
                if snap["cooldown_remaining_seconds"]>0:
                    free=0
                done_count=len(uncommitted)+sum(map(len,uncommitted_sections.values()))
                # No artificial delay when a task just finished. Backoff is
                # only for an empty pool; once drained, stop polling empty slots
                # while long stores finish and rely on the 30s heartbeat instead.
                if pending_exchange is None and now>=next_probe and (
                        (done_count and (free or done_count>=3 or now-last_exchange>=1))
                        or (not drained and free and now>=next_probe)
                        or now-last_exchange>=30):
                    stores=dict(uncommitted)
                    sections={sid:dict(keys) for sid,keys in uncommitted_sections.items()}
                    pending_ack_stores, pending_ack_sections = stores, sections
                    last_exchange=now
                    def do_exchange(slots=free,stores=stores,sections=sections):
                        begin=time.monotonic()
                        jobs,done=queue.exchange(owner,index,slots,stores,sections)
                        return jobs,done,time.monotonic()-begin
                    pending_exchange=coordinator.submit(do_exchange)
                waiting=set(active)
                if pending_exchange is not None:
                    waiting.add(pending_exchange)
                idle_start=time.monotonic() if not active else None
                if waiting:
                    done,_=wait(waiting,timeout=.15,return_when=FIRST_COMPLETED)
                else:
                    time.sleep(.1)
                    done=set()
                if idle_start is not None:
                    idle_seconds+=time.monotonic()-idle_start
                for future in done:
                    if future not in active:
                        continue
                    kind,sid,key,token=future.result()
                    last_task_finished=time.monotonic()
                    del active[future]
                    if kind=="section":
                        if key in section_finished.get(sid,{}):
                            raise ValueError("Duplicate native category")
                        section_finished.setdefault(sid,{})[key]=token
                        uncommitted_sections.setdefault(sid,{})[key]=token
                    else:
                        if sid in finished:
                            raise ValueError("Duplicate local store")
                        finished[sid]=token
                        uncommitted[sid]=token
    finally:
        transport.close()
        # Save the completed-work roster even if queue access remains broken.
        manifest = {"run_id": state["run_id"], "source_sha": state["source_sha"],
                    "epoch": state["epoch"], "owner": owner, "worker": index,
                    "wave": wave, "name": batch_name(state, index, wave),
                    "records": finished, "sections": section_finished}
        (base / "batch.json").write_text(
            json.dumps(manifest, sort_keys=True), encoding="utf8"
        )
        # All accepted store bodies must be persisted before artifact upload.
        compression_drain_start=time.monotonic()
        compressor.shutdown(wait=True)
        compression_drain_seconds=time.monotonic()-compression_drain_start
        try:
            for job in compression_jobs:
                job.result()
            if set(framed.stores) != set(finished) or section_finished:
                raise ValueError("Compressed store roster differs from completed tasks")
            res = framed.finalize()
            (base / "worker.index.json").write_text(
                json.dumps({"format": "fr-worker-frames-v1", "stores": res["index"]["stores"]},
                           ensure_ascii=False, separators=(",", ":")), encoding="utf8")
        except BaseException:
            framed.__exit__(*__import__("sys").exc_info())
            raise
    counts = dict(sorted(raw_http_counts.items()))
    recorded = sum(v for k, v in counts.items() if k != "retry_response")
    summary = {"run_id": state["run_id"], "source_sha": state["source_sha"],
               "epoch": state["epoch"], "shard_index": index, "public_ip": public_ip(),
               "thread_limit": worker_threads, "api": global_limiter.snapshot(),
               "captured_raw_http_responses": recorded,
               "captured_raw_http_by_type": counts,
               "completed": len(finished), "sections_completed": sum(len(x) for x in section_finished.values()),
                "wave": wave, "artifact_uploads": 1,
               "budget_exhausted": False,
               "timing": {"worker_seconds": round(time.monotonic()-started, 2),
                          "claim_seconds": round(claim_seconds, 2),
                          "idle_queue_seconds": round(idle_seconds, 2),
                           "local_commit_seconds": round(local_commit_seconds, 2),
                           "last_task_finish_seconds": round((last_task_finished or started)-started, 2),
                           "barrier_wait_seconds": round(time.monotonic()-(last_task_finished or started),2),
                           "compression_cpu_wall_sum_seconds":round(compression_seconds,2),
                           "compression_queue_wait_sum_seconds":round(compression_wait_seconds,2),
                           "compression_drain_seconds":round(compression_drain_seconds,2),
                           "compression_threads":compression_threads}}
    if hasattr(queue,"metrics"):
        summary["sb_queue"]=queue.metrics()
    (base / "summary.json").write_text(json.dumps(summary), encoding="utf8")
    proof={"frames_sha256":res["frames_sha256"],"frames_bytes":res["frames_bytes"],
           "index_sha256":digest_file(base/"worker.index.json"),
           "batch_sha256":digest_file(base/"batch.json"),
           "summary_sha256":digest_file(base/"summary.json")}
    temp=base.with_suffix(".ready.tmp")
    temp.write_text(json.dumps(proof),encoding="utf8")
    os.replace(temp,base.with_suffix(".ready.json"))
    print("FOODRADAR_DYNAMIC_WORKER=" + json.dumps(summary), flush=True)
    return summary

def verify_ready_batch(base, state, index, doc):
    """Reject missing/truncated/changed payloads before the SB completion RPC."""
    proof=json.loads(base.with_suffix(".ready.json").read_text(encoding="utf8"))
    for filename,key in (("batch.json","batch_sha256"),("summary.json","summary_sha256"),
                         ("worker.index.json","index_sha256"),("worker.frames.zst","frames_sha256")):
        if digest_file(base/filename)!=proof[key]:
            raise ValueError("Worker readiness checksum mismatch: "+filename)
    if (base/"worker.frames.zst").stat().st_size!=proof["frames_bytes"]:
        raise ValueError("Worker readiness size mismatch")
    idx=json.loads((base/"worker.index.json").read_text())
    summary=json.loads((base/"summary.json").read_text())
    if idx.get("format")!="fr-worker-frames-v1" or set(idx["stores"])!=set(doc["records"]) or summary["completed"]!=len(doc["records"]):
        raise ValueError("Worker readiness roster mismatch")
    for sid,token in doc["records"].items():
        lease={"token":token,"worker":index}
        folder=base/"tasks"/artifact_name(state,sid,lease)
        if {f.name for f in folder.iterdir()}!={"task.json"}:
            raise ValueError("Worker readiness has uncompressed or unexpected task data")
        task=json.loads((folder/"task.json").read_text())
        checks={name:entry[4] for name,entry in idx["stores"][sid].items()}
        from dynamic_crawl import validate_task_document
        validate_task_document(task,state,sid,lease,checks)
    return True


def finalize(index, artifact_id, discovery_file, queue=None, root=ROOT):
    shared, digest, ids = shared_identity(discovery_file)
    q = queue or runtime_queue()
    # The server validates the run-scoped owner and fencing token for each
    # finalized task; a worker does not need to read the entire shared pool.
    if hasattr(q, "finalize_batch"):
        state = {"run_id": shared["run_id"], "source_sha": shared["source_sha"],
                 "epoch": digest[:16]}
    else:
        state = q.read()
        verify_queue(state, shared, digest, ids)
    base = root / "data" / f"worker-batch-{index}"
    doc = json.loads((base / "batch.json").read_text())
    wave = int(os.getenv("FR_CRAWL_WAVE", "0"))
    for k, v in {"run_id": state["run_id"], "source_sha": state["source_sha"],
                 "epoch": state["epoch"], "worker": index, "wave": wave,
                 "name": batch_name(state, index, wave)}.items():
        if doc.get(k) != v:
            raise ValueError("Worker batch identity mismatch: " + k)
    if not isinstance(doc["records"], dict) or not set(doc["records"]) <= set(ids):
        raise ValueError("Invalid worker batch roster")
    if {p.name for p in (base/"tasks").iterdir()} != {
        artifact_name(state, sid, {"token": token}) for sid, token in doc["records"].items()
    }:
        raise ValueError("Worker batch task folders do not match manifest")
    sections = doc.get("sections", {})
    if sections:
        raise ValueError("Store-only batch must not contain category tasks")
    expected_folders = {sid + "-" + key + "-" + token
                        for sid, keys in sections.items() for key, token in keys.items()}
    actual_folders = {p.name for p in (base/"sections").iterdir()} if (base/"sections").exists() else set()
    if actual_folders != expected_folders:
        raise ValueError("Worker native section folders do not match manifest")
    verify_ready_batch(base,state,index,doc)
    t = time.monotonic()
    if hasattr(q,"finalize_batch"):
        count,section_count=q.finalize_batch(doc["owner"],doc["records"],sections,artifact_id,doc["name"])
    else:
        count = q.finish_batch(doc["owner"], doc["records"], artifact_id, doc["name"])
        section_count = q.finish_section_batch(doc["owner"], sections, artifact_id, doc["name"])
    print("FOODRADAR_BATCH_FINALIZED=" + json.dumps({"worker": index, "wave": wave,
          "stores": count, "sections": section_count, "artifact_id": artifact_id, "queue_commit_seconds": round(time.monotonic()-t, 2)}), flush=True)

def reset_terminated_wave(discovery_file, queue=None):
    q = queue or runtime_queue()
    shared, digest, ids = shared_identity(discovery_file)
    verify_queue(q.read(), shared, digest, ids)
    print("FOODRADAR_REQUEUED_TERMINATED_WAVE=" + str(q.reset_terminated_wave()), flush=True)

def main():
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["worker", "finalize", "recover", "live"])
    p.add_argument("--index", type=int, default=0)
    p.add_argument("--artifact-id", type=int)
    p.add_argument("--discovery-file", type=Path, default=ROOT/"data/discovery/discovery.json")
    a = p.parse_args()
    if a.command == "recover":
        reset_terminated_wave(a.discovery_file)
    elif a.command == "finalize":
        if not a.artifact_id or a.artifact_id <= 0:
            p.error("finalize requires a successful artifact upload ID")
        finalize(a.index, a.artifact_id, a.discovery_file)
    elif a.command=="live":
        from live_crawl_worker import run
        run(json.loads((ROOT/"config.json").read_text()),a.index,a.discovery_file)
    else:
        capture_worker(json.loads((ROOT/"config.json").read_text()), a.index, a.discovery_file)

if __name__ == "__main__":
    main()
