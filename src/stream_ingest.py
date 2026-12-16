"""Production ingestion: verify worker ZIPs and combine immutable Raw frames."""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime
import hashlib
import math
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time
import zipfile

import requests

from crawl_queue import artifact_name
from distributed_crawl import ROOT, TW, load_shared_discovery, merge_shards, shard_for_uuid
from release_policy import finished_matrix_failures
from dynamic_crawl import shared_identity, verify_queue, runtime_queue, validate_task_document, worker_reports
from raw_archive import FramedRawWriter
from discovery_evidence import FeedEvidence
from raw_io import digest_file, disk_report, safe_name


class GitHubSource:
    def __init__(self, repo, token, gate=None):
        self.gate = gate
        self.base = "https://api.github.com/repos/" + repo
        self.http = requests.Session()
        self.http.headers.update({"Authorization": "Bearer " + token,
            "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"})

    def get(self, path, **params):
        with self.http.get(self.base + path, params=params, timeout=(20, 120)) as response:
            response.raise_for_status()
            return response.json()

    def pages(self, path, key):
        result = []
        for page in range(1, 1001):
            data = self.get(path, per_page=100, page=page)[key]
            result.extend(data)
            if len(data) < 100:
                return result
        raise RuntimeError("GitHub pagination bound exceeded")

    @contextmanager
    def zip(self, artifact, directory):
        path = Path(directory) / (str(artifact["id"]) + ".zip")
        attempts = 8 if self.gate is not None else 3
        for attempt in range(attempts):
            try:
                if self.gate is not None:
                    self.gate.wait()
                with self.http.get(self.base + "/actions/artifacts/" + str(artifact["id"]) + "/zip",
                                   stream=True, timeout=(30, 180)) as response:
                    if self.gate is not None:
                        from fr_db.download_db_artifacts import backoff, transient
                        if transient(response):
                            self.gate.pause(backoff(response, attempt))
                    response.raise_for_status()
                    with path.open("wb") as out:
                        for chunk in response.iter_content(chunk_size=1024 * 1024):
                            if chunk:
                                out.write(chunk)
                expected = artifact.get("digest")
                if expected and expected != "sha256:" + digest_file(path):
                    raise ValueError("GitHub artifact ZIP SHA256 mismatch")
                break
            except (requests.RequestException, OSError):
                path.unlink(missing_ok=True)
                if attempt == attempts - 1:
                    raise
                time.sleep(min(60, 2 ** attempt))
        try:
            with zipfile.ZipFile(path) as archive:
                entries = [i for i in archive.infolist() if not i.is_dir()]
                names = [safe_name(i.filename) for i in entries]
                if len(names) != len(set(names)):
                    raise ValueError("Duplicate ZIP member")
                print("FOODRADAR_INPUT_ZIP=" + json.dumps({
                    "name": artifact["name"], "id": artifact["id"],
                    "zip_bytes": path.stat().st_size, "raw_bytes": sum(i.file_size for i in entries),
                    "files": len(entries)}), flush=True)
                yield archive, set(names)
        finally:
            path.unlink(missing_ok=True)


@contextmanager
def source_identity(run_id, sha, attempt):
    values = {"GITHUB_RUN_ID": str(run_id), "GITHUB_SHA": sha,
              "GITHUB_RUN_ATTEMPT": str(attempt)}
    old = {k: os.environ.get(k) for k in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for key, value in old.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def recovery_evidence(gh, run_id):
    """Read-only recovery of a completed whole-store run with all workers finalized."""
    run = gh.get("/actions/runs/" + run_id)
    if (run.get("status") != "completed" or run.get("conclusion") not in ("failure","cancelled","timed_out")
            or run.get("head_branch") != "main" or run.get("path") != ".github/workflows/crawl.yml"):
        raise ValueError("Recovery source is not a completed crawl workflow")
    jobs=gh.pages("/actions/runs/"+run_id+"/jobs?filter=all","jobs")
    discovery=[j for j in jobs if j["name"].startswith(("統一探索設定範圍","全台店家去重")) and j.get("conclusion")=="success"]
    if not discovery:raise ValueError("Recovery source lacks verified discovery")
    first=min(discovery,key=lambda j:j["started_at"])
    ingest=[j for j in jobs if j["name"].startswith(("第十六台","16｜")) and j.get("started_at")]
    # The immutable source SB registry and accepted Artifact tokens, verified below,
    # establish completeness even if one original worker required recovery.
    if ingest:
        stamp=min(j["started_at"] for j in ingest)
    else:
        completed=[j["completed_at"] for j in jobs if (re.fullmatch(r"(?:接手(?:[2-9][0-9]*)? )?爬蟲工作機 \d+(?: / 第 \d+ 台)?",j["name"]) or j["name"].startswith("接手 01")) and j.get("conclusion") in ("success","failure","cancelled","timed_out") and j.get("completed_at")]
        if not completed:raise ValueError("No completed crawler timestamp")
        stamp=max(completed)
    batch=datetime.fromisoformat(stamp.replace("Z","+00:00")).astimezone(TW).strftime("%Y%m%d%H%M%S")
    return run["head_sha"],int(first.get("run_attempt") or 1),batch,first["started_at"],first["completed_at"]


def select_feed_artifact(artifacts, *, epoch=None, started_at=None, completed_at=None):
    """Select the current SB epoch, or the exact discovery job time on legacy recovery."""
    prefix = "foodradar-shared-feed-"
    if epoch is not None:
        if re.fullmatch(r"[a-f0-9]{16}", epoch) is None:
            raise ValueError("Invalid SB epoch")
        matches = [a for a in artifacts if a["name"] == prefix + epoch and not a["expired"]]
    else:
        if not started_at or not completed_at:
            raise ValueError("Missing exact discovery job time for recovery")
        start = datetime.fromisoformat(started_at.replace("Z", "+00:00"))
        end = datetime.fromisoformat(completed_at.replace("Z", "+00:00"))
        matches = [a for a in artifacts if re.fullmatch(prefix + r"[a-f0-9]{16}", a["name"])
                   and not a["expired"]
                   and start <= datetime.fromisoformat(a["created_at"].replace("Z", "+00:00")) <= end]
    if len(matches) != 1:
        raise ValueError("Missing or ambiguous Feed evidence for the selected batch")
    return matches[0]


def read_worker(archive, names, state, artifact, expected, writer, reports_dir):
    manifest = json.loads(archive.read("batch.json"))
    summary = json.loads(archive.read("summary.json"))
    name = artifact["name"]
    match = re.fullmatch(r"fr-worker-([a-f0-9]{16})-(\d+)-w(\d{2,})", name)
    if match is None:
        raise ValueError("Invalid worker artifact name")
    epoch, worker, wave = match[1], int(match[2]), int(match[3])
    if epoch != state["epoch"] or not 0 <= worker < 15:
        raise ValueError("Worker epoch or index mismatch")
    for key, value in {"run_id": state["run_id"], "source_sha": state["source_sha"],
            "epoch": epoch, "worker": worker, "wave": wave, "name": name}.items():
        if manifest.get(key) != value:
            raise ValueError("Worker manifest mismatch: " + key)
    for key, value in {"run_id": state["run_id"], "source_sha": state["source_sha"],
            "epoch": epoch, "shard_index": worker, "wave": wave}.items():
        if summary.get(key) != value:
            raise ValueError("Worker summary mismatch: " + key)
    records = manifest.get("records")
    if (not isinstance(records, dict) or manifest.get("sections")
            or summary.get("completed") != len(records) or summary.get("sections_completed", 0)):
        raise ValueError("Worker roster or summary is not whole-store capture")
    if expected is not None and not set(expected).issubset(records):
        raise ValueError("Artifact is missing finalized task pool stores")
    selected=set(records) if expected is None else set(expected)
    has_framed = "worker.frames.zst" in names and "worker.index.json" in names
    folders = defaultdict(set)
    for path in names - {"batch.json", "summary.json", "worker.frames.zst", "worker.index.json"}:
        pieces = path.split("/", 2)
        if len(pieces) != 3 or pieces[0] != "tasks":
            raise ValueError("Unexpected worker ZIP member: " + path)
        folders[pieces[1]].add(pieces[2])
    expected_folders = set()
    stores, checks, selected_checks = [], {}, {}
    store_checks={}
    for sid, token in records.items():
        if not re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", sid) or not re.fullmatch(r"[a-f0-9]{32}", token):
            raise ValueError("Invalid store or lease identity")
        lease = {"worker": worker, "token": token}
        if expected is not None and sid in selected:
            row = expected[sid]
            if (row["worker"] != worker or row["token"] != token
                    or row.get("owner") != manifest.get("owner")
                    or int(row["artifact_id"]) != int(artifact["id"])):
                raise ValueError("Artifact lease differs from finalized task pool")
        folder = artifact_name(state, sid, lease)
        expected_folders.add(folder)
        prefix = "tasks/" + folder + "/"
        doc = json.loads(archive.read(prefix + "task.json"))
        claimed = doc["responses"]
        store_checks[sid]=claimed
        actual_names = folders[folder]
        expected_set = {"task.json"} if has_framed else ({"task.json"} | {"raw/" + key for key in claimed})
        if actual_names != expected_set:
            raise ValueError("Task ZIP member list mismatch")
        validate_task_document(doc, state, sid, lease, claimed)
        if doc["store"].get("catalog_deferred") or doc["store"].get("catalog_deferred_children"):
            raise ValueError("Deferred catalogs are not whole-store results")
        if not has_framed and sid in selected:
            ordered = sorted(claimed, key=lambda key: (key != doc["store"].get("response_path"), key))
            members = [(rel, archive.read(prefix + "raw/" + rel), claimed[rel]) for rel in ordered]
            writer.add_store_group(sid, members)
        for rel, sha in claimed.items():
            if rel in checks:
                raise ValueError("Duplicate raw body within worker")
            checks[rel] = sha
        if sid in selected:
            stores.append(doc["store"])
            selected_checks.update(claimed)
    if set(folders) != expected_folders:
        raise ValueError("Unexpected or missing task folders")
    if has_framed:
        worker_index = json.loads(archive.read("worker.index.json"))
        if set(worker_index.get("stores") or {}) != set(records):
            raise ValueError("Worker frame index store roster mismatch")
        # Verify each store's index against its own task, not just the aggregate.
        for sid in records:
            indexed = worker_index["stores"][sid]
            if {name: entry[4] for name, entry in indexed.items()} != store_checks[sid]:
                raise ValueError("Worker per-store index mismatch")
        with archive.open("worker.frames.zst") as src:
            writer.append_verified_worker_frames(src, worker_index, checks, selected_stores=selected)
    folder = reports_dir / name
    folder.mkdir(parents=True, exist_ok=False)
    (folder / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
    return worker, stores, selected_checks


def valid_metric_number(value):
    return type(value) in (int,float) and math.isfinite(value) and value>=0


def prefer_final_metrics(summary, totals):
    """Diagnostic sidecars must never block or falsify verified Raw publication."""
    result=dict(summary)
    result["final_metrics_available"]=False
    if not totals:
        return result
    try:
        identities={(m["attempt"],m["wave"]) for m in totals}
        if len(identities)!=len(totals):
            raise ValueError("Duplicate final worker metric identity")
        categories={
            "api":("requests","successes","rate_limit_events"),
            "sb_queue":("rpc_calls","http_429","retry_seconds","http_seconds"),
            "timing":("worker_seconds","claim_seconds","compression_cpu_wall_sum_seconds","artifact_upload_seconds"),
        }
        merged={}
        for category,required in categories.items():
            if any(not isinstance(m.get(category),dict) for m in totals):
                raise ValueError("Invalid metric category "+category)
            keys=set(required)
            if category=="timing" and all("idle_queue_seconds" in m[category] for m in totals):
                keys.add("idle_queue_seconds")
            for k in keys:
                if not all(valid_metric_number(m[category].get(k)) for m in totals):
                    raise ValueError("Missing or invalid metric "+category+"/"+k)
            merged[category]={k:round(sum(m[category][k] for m in totals),3) for k in keys}
        if not all(type(m.get("artifact_uploads")) is int and m["artifact_uploads"]>=0 for m in totals):
            raise ValueError("Invalid upload count")
        uploads=sum(m["artifact_uploads"] for m in totals)
        if uploads<summary.get("artifact_uploads",0) or any(merged["api"][k]<summary.get("api",{}).get(k,0) for k in categories["api"]):
            raise ValueError("Final metrics incomplete relative to accepted checkpoints")
        result.update(merged,artifact_uploads=uploads,final_metrics_available=True,
                      public_ip=totals[-1].get("public_ip"))
    except (ValueError,KeyError,TypeError,OverflowError) as exc:
        print("CRAWL_METRICS_FALLBACK="+str(exc),flush=True)
    return result


def merge_parallel_workers(workers, state, accepted, writer, reports_dir, stage,
                           owners, by_worker, checks_by_worker, parallelism):
    """15 source groups download and validate independently, then write disjoint ranges."""
    from concurrent.futures import ThreadPoolExecutor
    from fr_db.download_db_artifacts import Gate
    from parallel_raw_merge import active_seconds, append_verified_parts

    gate = Gate()
    groups = [[] for _ in range(15)]
    for artifact in workers:
        index = int(re.search(r"-(\d+)-w(\d+)$", artifact["name"]).group(1))
        if not 0 <= index < 15:
            raise ValueError("Invalid parallel worker index")
        groups[index].append(artifact)

    with tempfile.TemporaryDirectory(prefix="parallel-workers-", dir=stage) as scratch:
        root = Path(scratch)

        def merge_group(index):
            directory = root / str(index)
            directory.mkdir()
            source = GitHubSource(os.environ["GITHUB_REPOSITORY"], os.environ["GH_TOKEN"], gate=gate)
            intervals, stores, checks = [], [], {}
            try:
                with FramedRawWriter(directory / "part.frames.zst") as part:
                    for artifact in groups[index]:
                        start = time.monotonic()
                        with source.zip(artifact, directory) as (archive, names):
                            intervals.append((start, time.monotonic()))
                            if artifact["name"] not in accepted:
                                if json.loads(archive.read("batch.json")).get("records") != {}:
                                    continue
                            worker, rows, verified = read_worker(
                                archive, names, state, artifact,
                                accepted.get(artifact["name"], {}), part, reports_dir)
                        if worker != index or set(checks).intersection(verified):
                            raise ValueError("Duplicate response or invalid worker group")
                        stores.extend(rows)
                        checks.update(verified)
                    sealed = part.finalize()
                if part.checks != checks:
                    raise ValueError("Parallel group response inventory mismatch")
                return part, sealed["frames_sha256"], stores, checks, intervals
            finally:
                source.http.close()

        started = time.monotonic()
        with ThreadPoolExecutor(max_workers=parallelism) as pool:
            results = list(pool.map(merge_group, range(15)))
        # Resolve global duplicates and compare the complete central roster BEFORE writing.
        for index, (part, digest, stores, checks, intervals) in enumerate(results):
            for store in stores:
                sid = store["store_uuid"]
                if sid in owners:
                    raise ValueError("Store was captured in more than one accepted artifact")
                owners[sid] = index
            by_worker[index].extend(stores)
            checks_by_worker[index].update(checks)
        if set(owners) != set(state["completed"]):
            raise ValueError("Worker artifacts do not cover exactly the finalized store records")
        append_verified_parts(writer, [(r[0], r[1]) for r in results], parallelism)
        download_seconds = active_seconds([interval for r in results for interval in r[4]])
        elapsed = time.monotonic() - started
        print("爬蟲第16台平行彙整完成："
              f"{parallelism} 路、{len(workers)} 份成果、{len(owners)} 間店，"
              f"下載活動 {download_seconds:.1f} 秒，整體彙整 {elapsed:.1f} 秒", flush=True)
        disk_report("parallel_workers_complete", stage, verified_stores=len(owners),
                    raw_bytes=writer.raw_bytes, archive_bytes=writer._fp.tell())
        return download_seconds


def run(source_run_id=None):
    config = json.loads((ROOT / "config.json").read_text())
    current_run = os.environ["GITHUB_RUN_ID"]
    source_run = str(source_run_id or current_run)
    reuse = source_run != current_run
    if not source_run.isdigit():
        raise ValueError("Invalid source run ID")
    gh = GitHubSource(os.environ["GITHUB_REPOSITORY"], os.environ["GH_TOKEN"])
    snapshot_attempt = None
    if os.environ.get("FR_QUEUE_BACKEND") == "runner":
        from runner_pool.service import file_identity
        snapshot_run, snapshot_attempt, snapshot_phase = file_identity(os.environ["FR_RUNNER_POOL_FILE"])
        if snapshot_run != source_run or snapshot_phase != "crawl":
            raise ValueError("Wrong crawl recovery snapshot identity")
    if reuse:
        sha, attempt, batch, discovery_start, discovery_end = recovery_evidence(gh, source_run)
        from sb_task_pool import SupabaseQueue
        attempt = snapshot_attempt if snapshot_attempt is not None else attempt
        state = SupabaseQueue(ROOT,source_run,attempt).read()
        if state["run_id"]!=source_run or state["source_sha"]!=sha:
            raise ValueError("Original crawl task pool no longer available; use explicit replay instead")
    else:
        from pool_identity import identity
        sha, attempt = os.environ["GITHUB_SHA"], snapshot_attempt if snapshot_attempt is not None else identity()[1]
        jobs = gh.pages("/actions/runs/" + source_run + "/jobs?filter=all", "jobs")
        ingest_jobs = [j for j in jobs if j["name"].startswith(("第十六台", "16｜")) and j.get("started_at")]
        if not ingest_jobs:
            raise ValueError("Cannot establish immutable Raw batch timestamp")
        batch = datetime.fromisoformat(min(j["started_at"] for j in ingest_jobs).replace("Z", "+00:00")).astimezone(TW).strftime("%Y%m%d%H%M%S")
        # Read the only live store roster before selecting any GitHub artifact.
        state = runtime_queue({"pool_run_id": source_run, "pool_attempt": attempt}).read()
        if state["run_id"] != source_run or state["source_sha"] != sha:
            raise ValueError("SB task pool belongs to another crawl")
    ingest_started=time.monotonic()
    stage = ROOT / "data/raw-stage"
    stage.mkdir(parents=True, exist_ok=False)
    reports_dir = ROOT / "data/worker-summaries"
    parts = ROOT / "data/parts"
    discovery = ROOT / "data/discovery"
    discovery.mkdir(parents=True, exist_ok=False)
    artifacts = gh.pages("/actions/runs/" + source_run + "/artifacts", "artifacts")
    final_metrics = defaultdict(list)
    metrics_prefix = "fr-crawl-metrics-" + state["epoch"] + "-"
    for a in artifacts:
        match = re.fullmatch(re.escape(metrics_prefix)+r"(\d+)-a(\d+)-w(\d+)",a["name"])
        if not match or a["expired"]:
            continue
        index, attempt_no, wave_no = map(int,match.groups())
        try:
            with gh.zip(a, stage) as (z,names):
                if names != {"worker.json"}:
                    raise ValueError("Unexpected worker metrics members")
                m=json.loads(z.read("worker.json"))
            if not 0<=index<15 or any(m.get(k)!=v for k,v in {"run_id":source_run,"source_sha":sha,"epoch":state["epoch"],"shard_index":index,"attempt":attempt_no,"wave":wave_no}.items()):
                raise ValueError("Wrong worker metrics identity")
            final_metrics[index].append(m)
        except Exception as exc:
            print("CRAWL_METRICS_UNAVAILABLE="+str(exc),flush=True)
    download_seconds=0.0
    feed = select_feed_artifact(artifacts, epoch=state["epoch"])
    download_started=time.monotonic()
    with gh.zip(feed, stage) as (z, names):
        download_seconds+=time.monotonic()-download_started
        for name in names:
            if name != "discovery.json" and not (name.startswith("raw/feed/") and name.endswith(".body")) and not re.fullmatch(r"raw/feed-packs/shard-\d{2}\.(?:frames|index\.json)\.zst",name):
                raise ValueError("Unexpected feed ZIP member: " + name)
            dest = discovery / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            with z.open(name) as src, dest.open("xb") as out:
                shutil.copyfileobj(src, out, length=1024 * 1024)
    discovery_file = discovery / "discovery.json"
    with source_identity(source_run, sha, attempt):
        shared, digest, ids = shared_identity(discovery_file)
        discovered, _, _, _ = load_shared_discovery(discovery_file, config, discovery, -1, validated_manifest=shared)
        verify_queue(state, shared, digest, ids)
        ids = state["tasks"]
        failed = finished_matrix_failures(state)
        failed_records = {sid: {"store_uuid":sid,"store_url":discovered[sid]["store_url"],
                                "success":False,"error":detail["reason"],"retry_count":detail["attempt"]}
                          for sid, detail in failed.items()}
        accepted = defaultdict(dict)
        for sid, lease in state["completed"].items():
            accepted[lease["batch_name"]][sid] = lease
    if feed["name"] != "foodradar-shared-feed-" + state["epoch"]:
        raise ValueError("Discovery artifact epoch mismatch")
    workers = [a for a in artifacts if a["name"].startswith("fr-worker-" + state["epoch"] + "-") and not a["expired"]]
    if len({a["name"] for a in workers}) != len(workers):
        raise ValueError("Ambiguous worker artifact names")
    if not set(accepted) <= {a["name"] for a in workers}:
        raise ValueError("Finalized worker artifact is missing")
    workers.sort(key=lambda a: tuple(map(int, re.search(r"-(\d+)-w(\d+)$", a["name"]).groups())))
    owners, by_worker, checks_by_worker = {}, defaultdict(list), defaultdict(dict)
    archive_path = stage / "capture.frames.zst"
    index_path = stage / "capture.index.json.zst"
    disk_report("before_stream", stage, source_run=source_run, reuse=reuse)
    with FramedRawWriter(archive_path, index_path) as writer:
        with FeedEvidence(discovery/"raw") as evidence:
            expected=shared["raw_checksums"]
            if set(evidence.sources)!=set(expected):
                raise ValueError("Feed inventory changed after discovery validation")
            packed=set()
            for frames,index in evidence.packs:
                names=set(index["non_db_responses"])
                writer.append_verified_worker_frames(frames,index,{name:expected[name] for name in names})
                packed.update(names)
            for name in sorted(set(expected)-packed):
                writer.add_non_db(name,evidence.read(name),expected[name])
            checks_by_worker[0].update(expected)
        shutil.rmtree(discovery / "raw")
        parallelism = int(os.getenv("FR_INGEST_PARALLEL_WORKERS", "15"))
        if not 1 <= parallelism <= 15:
            raise ValueError("Invalid Raw ingestion parallelism")
        if parallelism > 1:
            download_seconds += merge_parallel_workers(
                workers, state, accepted, writer, reports_dir, stage, owners,
                by_worker, checks_by_worker, parallelism)
        else:
            for a in workers:
                download_started=time.monotonic()
                with gh.zip(a, stage) as (z, names):
                    download_seconds+=time.monotonic()-download_started
                    # Empty artifacts still carry real timing and API evidence.
                    # Ignore stale recovery artifacts with unaccepted nonempty leases.
                    if a["name"] not in accepted:
                        if json.loads(z.read("batch.json")).get("records") != {}:
                            continue
                    worker, stores, checks = read_worker(z, names, state, a,
                        accepted.get(a["name"], {}), writer, reports_dir)
                for store in stores:
                    sid = store["store_uuid"]
                    if sid in owners:
                        raise ValueError("Store was captured in more than one accepted artifact")
                    owners[sid] = worker
                by_worker[worker].extend(stores)
                checks_by_worker[worker].update(checks)
                disk_report("worker_complete", stage, worker=worker + 1,
                            verified_stores=len(owners), raw_bytes=writer.raw_bytes,
                            archive_bytes=archive_path.stat().st_size)
        if set(owners) != set(state["completed"]):
            raise ValueError("Worker artifacts do not cover exactly the finalized store records")
        # Failed stores get explicit manifest entries, never fabricated HTTP bodies.
        # Their empty index groups preserve the original roster and let DB tasks
        # quarantine these stores instead of treating them as absent or removed.
        for sid, record in sorted(failed_records.items()):
            worker = shard_for_uuid(sid, 15)  # bookkeeping only; failed leases have no owner
            owners[sid] = worker
            by_worker[worker].append(record)
            writer.add_store_group(sid, [])
        if set(owners) != set(ids):
            raise ValueError("Worker artifacts and terminal failures do not cover discovery")
        writer.finalize(batch_id=batch)
        response_checks = writer.checks
        raw_bytes = writer.raw_bytes
    disk_report("archive_complete", stage, raw_bytes=raw_bytes,
                archive_bytes=archive_path.stat().st_size, stores=len(owners))
    archive_bytes = archive_path.stat().st_size
    for index in range(15):
        summary = worker_reports(reports_dir, state, index)
        summary = prefer_final_metrics(summary, final_metrics[index])
        folder = parts / f"foodradar-raw-shard-{index}"
        folder.mkdir(parents=True, exist_ok=False)
        # Only metadata is written; Raw is already inside the single archive.
        stores = by_worker[index]
        meta = {"format": "foodradar-shard-v1", "run_id": source_run,
            "source_sha": sha, "shard_index": index, "shard_count": 15,
            "public_ip": summary.get("public_ip"), "feed_pages": shared["feed_pages"],
            "shared_discovery_digest": digest, "shared_owners": owners,
            "discovered_store_uuids": ids, "assigned_store_uuids": sorted(s["store_uuid"] for s in stores),
            "stores": stores, "thread_limit": summary.get("thread_limit", 8),
            "api": summary.get("api", {}), "responses": checks_by_worker[index],
            "worker_waves": summary.get("wave_count", 0), "worker_ips": summary.get("worker_ips", []),
            "artifact_uploads": summary.get("artifact_uploads", 0), "timing": summary.get("timing", {}),
            "sb_queue": summary.get("sb_queue", {}),
            "final_metrics_available":summary["final_metrics_available"]}
        (folder / "shard.json").write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
    # On a resume retry, never overwrite an immutable HF batch. Prove its
    # exact store/response metadata and remote archive SHA before reusing it.
    existing = None
    # Same-run retries and explicit resumes obey identical immutable checks.
    from huggingface_hub import HfApi, hf_hub_download
    api = HfApi(token=os.environ["HF_TOKEN"])
    manifest_path = f"{config['hf_folder']}/{batch}/manifest.json"
    if api.file_exists(config["hf_repo_id"], manifest_path, repo_type="dataset"):
        existing = json.loads(Path(hf_hub_download(config["hf_repo_id"], manifest_path,
            repo_type="dataset", token=os.environ["HF_TOKEN"])).read_text(encoding="utf8"))
        captured = {s["store_uuid"]: {k:v for k,v in s.items() if k!="catalog_deferred"} for group in by_worker.values() for s in group}
        archived = {s["store_uuid"]: s for s in existing["stores"]}
        if (existing["batch_id"] != batch or existing["responses"] != response_checks
                or captured != archived):
            raise ValueError("Existing HF Raw differs from this original crawl")
        entries = api.get_paths_info(config["hf_repo_id"], [existing["archive_path"]],
                                     repo_type="dataset", expand=True)
        lfs = getattr(entries[0], "lfs", None) if len(entries) == 1 else None
        sha256 = lfs.get("sha256") if isinstance(lfs, dict) else getattr(lfs, "sha256", None)
        if not sha256 or sha256 != existing["archive_sha256"]:
            raise ValueError("Existing HF Raw archive SHA256 not verified")
        if existing.get("format")=="foodradar-immutable-http-body-v2":
            import zstandard as zstd
            remote_index=Path(hf_hub_download(config["hf_repo_id"],existing["index_path"],repo_type="dataset",token=os.environ["HF_TOKEN"]))
            if digest_file(remote_index)!=existing["index_sha256"]:
                raise ValueError("Existing HF Raw index SHA256 not verified")
            with remote_index.open("rb") as f, zstd.ZstdDecompressor().stream_reader(f) as reader:
                idx=json.load(reader)
            if idx["batch_id"]!=batch or set(idx["stores"])!=set(captured):
                raise ValueError("Existing HF Raw index identity differs")
            indexed={name:entry[4] for group in [*idx["stores"].values(),idx["non_db_responses"]] for name,entry in group.items()}
            if indexed!=response_checks:
                raise ValueError("Existing HF Raw index member inventory differs")
    # Capture the original discovery timestamp, not a later replay or DB time.
    discovery_started_at = None
    # Report actual job times separately from capture/checkpoint durations.
    try:
        source_jobs=gh.pages("/actions/runs/" + source_run + "/jobs?filter=all", "jobs")
        discovery_jobs=[j for j in source_jobs if j.get("conclusion")=="success" and j.get("started_at") and j.get("completed_at") and j["name"].startswith(("統一探索設定範圍","全台掃描點位分工","店家探索工作機","全台店家去重"))]
        stamp=lambda value:datetime.fromisoformat(value.replace("Z","+00:00"))
        discovery_seconds=(max(stamp(j["completed_at"]) for j in discovery_jobs)-min(stamp(j["started_at"]) for j in discovery_jobs)).total_seconds() if discovery_jobs else None
        prefix = "店家探索工作機" if config.get("project") == "frt" else "統一探索設定範圍"
        starts = [stamp(j["started_at"]) for j in discovery_jobs if j["name"].startswith(prefix) and int(j.get("run_attempt") or 1) == attempt]
        if starts:
            discovery_started_at = min(starts).astimezone(TW).isoformat()
    except Exception:
        discovery_seconds=None
    phase_metrics={"discovery_started_at":discovery_started_at,"discovery_seconds":discovery_seconds,"artifact_download_seconds":round(download_seconds,3),"raw_stream_prepare_seconds":round(time.monotonic()-ingest_started,3)}
    if shared.get("crawl_scope"):
        config["crawl_scope"] = shared["crawl_scope"]
    verified=merge_shards(config, parts, count=15, discovery_file=discovery_file, upload_raw=existing is None,
                 prepared_archive=archive_path, prepared_index=index_path, verified_checks=checks_by_worker,
                 batch_override=batch, expected_store_ids=ids, phase_metrics=phase_metrics)
    if existing is not None:
        local_record=dict(existing)
        local_record.update(format="foodradar-immutable-http-body-v2",archive_path=f"Raw/{batch}/capture.frames.zst",
                            index_path=f"Raw/{batch}/capture.index.json.zst",
                            archive_sha256=digest_file(archive_path),frames_sha256=digest_file(archive_path),
                            index_sha256=digest_file(index_path))
        (stage/"manifest.json").write_text(json.dumps(local_record,ensure_ascii=False,separators=(",",":")),encoding="utf-8")
    mf=stage/"manifest.json"
    raw_meta={"batch_id":batch,"manifest_sha256":digest_file(mf),"index_sha256":digest_file(index_path),"frames_sha256":digest_file(archive_path),"frames_bytes":archive_path.stat().st_size}
    (stage/"raw-receipt.json").write_text(json.dumps(raw_meta),encoding="utf-8")
    receipt={"source_run_id":str(source_run),"source_sha":sha,
             "batch_id":verified["batch"],"stores":verified["captured_stores"],
             "source_attempt":attempt,"epoch":state["epoch"],
             "recovery_run_id":current_run if reuse else None}
    if os.getenv("FRT_DELIVERY_PROJECTION") == "1":
        # The validated store roster is already in memory. Never re-read Feed bodies.
        from fr_db.delivery_projection import project_verified_discovery, write_roster
        identity = {**receipt, "discovery_sha256": digest,
                    "raw_receipt_sha256": digest_file(stage/"raw-receipt.json")}
        projection = project_verified_discovery(shared, discovered, identity)
        write_roster(stage/"delivery-roster.json.zst", projection)
        (stage/"delivery-identity.json").write_text(
            json.dumps(projection["source"], sort_keys=True), encoding="utf-8")
        print("FRT_DELIVERY_PROJECTION_POINTS=" + str(len(projection["points"])), flush=True)
    file=ROOT/"data"/"fr-db-source.json"
    file.write_text(json.dumps(receipt,ensure_ascii=False,sort_keys=True),encoding="utf-8")
    print("FR_DB_VERIFIED_SOURCE="+json.dumps(receipt),flush=True)
    print("FOODRADAR_STREAM_INGEST_COMPLETE=" + json.dumps({
        "source_run": source_run, "reused": reuse, "stores": len(owners),
        "responses": len(response_checks), "raw_bytes": raw_bytes,
        "archive_bytes": archive_bytes}), flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--source-run-id")
    args = p.parse_args()
    run(args.source_run_id)
