"""FRT DB 16: verify durable working-machine results and WRITE only.

No Raw decoding, price comparisons, ABA checks or historical replay are
permitted in this stage. All price/offer data is immutable worker output.
"""
from __future__ import annotations
import argparse
import hashlib
import io
import json
import os
try:
    import resource
except ImportError:
    resource = None
import shutil
import sqlite3
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import zstandard as zstd

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db")]
from compact_direct import CompactStore
from db_task_pool import DBTaskPool
from state_pack import load_shop, FORMAT
from price_retention import retention_cutoff
from release_policy import require_failure_budget

TW=timezone(timedelta(hours=8))


def merge_artifacts(directory, registry, working_file, plan, *, flush_every=250):
    expected={}
    for row in registry:
        if row["status"]!="completed":
            raise RuntimeError("Unresolved working-machine store task")
        sid=row["store_uuid"]
        if sid in expected:
            raise ValueError("Duplicate source store registry")
        meta=row.get("result") or {}
        if not meta.get("artifact") or not meta.get("sha256"):
            raise ValueError("Store completion has no durable artifact/checksum")
        expected[sid]=meta
    if plan.get("weights") is not None and set(expected)!=set(plan["weights"]):
        raise ValueError("DB result identities differ from planned roster")
    if len(expected)!=int(plan["stores"]):
        raise ValueError("DB store roster incomplete")
    if working_file.exists():
        raise FileExistsError("Refuse to replace a prior working SQLite")
    working_file.parent.mkdir(parents=True,exist_ok=True)
    seen=set()
    counts=Counter()
    by_batch={batch:Counter() for batch in plan["selected_batches"]}
    started=time.monotonic()
    cpu_started=time.process_time()
    part=CompactStore(working_file,empty=True)
    artifacts=0
    cutoff=retention_cutoff(datetime.fromisoformat(plan['retention_at'])) if plan.get('retention_at') else None
    state_index={}
    state_dir=working_file.parent/'state'
    state_dir.mkdir(exist_ok=True)
    final_pack=(state_dir/'stores.pack.zst').open('wb') if cutoff else None
    try:
        for path in sorted(directory.glob("frt-db-output-*/stores.jsonl.zst")):
            artifact=path.parent.name
            artifacts+=1
            frames_path=path.parent/"state.frames.zst"
            frames_fp=frames_path.open("rb") if frames_path.is_file() else None
            try:
                with path.open("rb") as fp:
                    with zstd.ZstdDecompressor().stream_reader(fp) as stream:
                        with io.TextIOWrapper(stream,encoding="utf-8") as records:
                            for line in records:
                                payload=line.encode("utf-8")
                                record=json.loads(line)
                                sid=record["store_uuid"]
                                source=expected.get(sid)
                                if source is None or source["artifact"]!=artifact:
                                    # A failed/recovered worker may have uploaded
                                    # uncommitted evidence, never ingest those rows.
                                    continue
                                if sid in seen or hashlib.sha256(payload).hexdigest()!=source["sha256"]:
                                    raise ValueError("Duplicate or corrupted store contribution")
                                shop=record.get("shop")
                                if cutoff:
                                    retention=record.get("retention") or {}
                                    if retention.get("cutoff")!=cutoff or "frame" not in record:
                                        raise ValueError("Missing common worker retention proof")
                                    counts["retired_observations"]+=int(retention["removed_observations"])
                                    for key,value in retention["lifecycle"].items():
                                        counts[key]+=int(value)
                                    if record["frame"]:
                                        offset,size,sha,compressed_sha=record["frame"]
                                        if offset<0 or size<=0 or frames_fp is None:
                                            raise ValueError("Invalid worker State frame")
                                        frames_fp.seek(offset)
                                        frame=frames_fp.read(size)
                                        if len(frame)!=size or hashlib.sha256(frame).hexdigest()!=compressed_sha:
                                            raise ValueError("Corrupted worker State frame")
                                        shop=load_shop(sid,{sid:[0,size,sha]},lambda a,b:frame[a:a+b])
                                        state_index[sid]=[final_pack.tell(),size,sha]
                                        final_pack.write(frame)
                                if shop:
                                    if shop[0]["store_uuid"]!=sid or any(
                                        p["store_uuid"]!=sid for p in shop[1]):
                                        raise ValueError("Cross-store product or quote")
                                    if any(str(quote[1])!=sid for quote in shop[2]):
                                        raise ValueError("Cross-store price history")
                                    # Data is precomputed by 01-15; write only.
                                    part.put_shop(*shop)
                                    counts["stores"]+=1
                                    counts["products"]+=len(shop[1])
                                    counts["history_prices"]+=len(shop[2])
                                else:
                                    counts["excluded_no_history"]+=1
                                for batch, batch_count in record.get("counts",{}).items():
                                    if batch not in by_batch:
                                        raise ValueError("Unknown historical batch in worker output")
                                    by_batch[batch].update(batch_count)
                                seen.add(sid)
                                if len(seen)%flush_every==0:
                                    part.flush()
                                    print("FRT_DB16_WRITE_PROGRESS="+json.dumps({
                                        "stores_verified":len(seen),"total":len(expected),
                                        "sqlite_bytes":working_file.stat().st_size,
                                        "elapsed_seconds":round(time.monotonic()-started,2),
                                        "peak_memory_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,1) if resource else 0.0,
                                        "cpu_seconds":round(time.process_time()-cpu_started,2),
                                        "available_disk_gib":round(shutil.disk_usage(working_file.parent).free/1024**3,2)
                                    }),flush=True)
            finally:
                if frames_fp is not None:
                    frames_fp.close()
        if seen!=set(expected):
            missing=set(expected)-seen
            raise RuntimeError(f"DB 16 received incomplete durable worker results: {len(missing)} stores missing")
        previous=plan.get("previous") or {}
        metadata=dict(previous.get("metadata") or {})
        batches=list(previous.get("batches") or [])
        for batch in plan["selected_batches"]:
            when=datetime.strptime(batch,"%Y%m%d%H%M%S").replace(tzinfo=TW).isoformat()
            cnt=by_batch[batch]
            batches.append([batch,when,cnt["stores"],cnt["products"],
                            cnt["fallback_stores"],cnt["fallback_products"]])
        # Missing timestamps in older Raw must not inherit a different batch's time.
        if plan.get("discovery_started_at"):
            metadata["discovery_started_at"]=plan["discovery_started_at"]
        elif plan.get("selected_batches"):
            metadata.pop("discovery_started_at",None)
        metadata.update({
            "latest_batch":plan["batch_id"],
            "raw_source":"Raw/",
            "raw_snapshot_count":str(len(batches)),
            "history_retention_days":"60",
        })
        if cutoff:
            for batch,expected_count in plan.get("batch_stores",{}).items():
                cnt=by_batch[batch]
                if cnt["_task"]!=expected_count or cnt["_observed"]+cnt["_excluded"]!=expected_count:
                    raise ValueError("Verified Raw store accounting differs")
                require_failure_budget(cnt["_excluded"],expected_count)
                total=cnt["_observed"]
                if not total or (total>=50 and cnt["_menu"]==0):
                    raise ValueError("Unusable verified menu batch")
                if total>=100 and 9<=int(batch[8:10])<=22 and cnt["_valid"]*20<total and cnt["_banner"]*10>=total*9 and cnt["_menu"]*20<total:
                    raise ValueError("Suspected broken delivery-location capture")
            metadata.update(price_history_cutoff=cutoff,price_history_retention_days="60")
            final_pack.close()
            (state_dir/"stores.index.json.zst").write_bytes(zstd.ZstdCompressor(level=12).compress(
                json.dumps({"format":FORMAT,"stores":state_index},separators=(",",":")).encode()))
        part.set_globals(metadata,batches)
        part.flush()
        if part.conn.execute("PRAGMA integrity_check").fetchone()[0]!="ok":
            raise ValueError("Working SQLite failed integrity_check")
        if part.conn.execute("SELECT COUNT(*) FROM shop_state").fetchone()[0]!=counts["stores"]:
            raise ValueError("Working SQLite store inventory differs")
        if part.conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]!=counts["stores"]:
            raise ValueError("Working SQLite historical price inventory differs")
        metrics={
            **dict(counts),"verified_tasks":len(seen),"artifacts":artifacts,
            "sqlite_uncompressed_bytes":working_file.stat().st_size,
            "run_seconds":round(time.monotonic()-started,3),
            "cpu_seconds":round(time.process_time()-cpu_started,3),
            "peak_memory_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,1) if resource else 0.0,
        }
        return metrics
    finally:
        if final_pack is not None and not final_pack.closed:
            final_pack.close()
        part.close()


def artifact_registry(directory, pool, plan):
    """Use local immutable manifests; ask SB for only authoritative group digests.

    A lost lease can leave extra uncommitted artifacts. Verify exactly the
    committed group, falling back to per-store registry only on a conflict.
    """
    proof=pool.artifact_digests()
    if not isinstance(proof,dict) or proof.get("mode")!="artifact_digest_v1":
        raise ValueError("DB pool compact proof protocol missing")
    groups=proof.get("groups")
    if not isinstance(groups,list):
        raise ValueError("Invalid DB pool compact proof")
    rows=[]; seen=set(); names=set()
    expected=set(plan["weights"])
    for group in groups:
        name=group["artifact"]
        if (not isinstance(name,str) or not __import__("re").fullmatch(r"frt-db-output-[A-Za-z0-9-]+",name)
                or name in names or not __import__("re").fullmatch(r"[a-f0-9]{64}",group["sha256"] or "")):
            raise ValueError("Invalid compact artifact identity")
        names.add(name)
        path=directory/name/"finalize.json"
        if not path.is_file():
            raise FileNotFoundError(path)
        meta=json.loads(path.read_text(encoding="utf-8"))
        if meta.get("artifact")!=name or meta.get("source_run_id")!=plan["source_run_id"]:
            raise ValueError("Wrong local artifact identity")
        records=meta["stores"]
        digest=hashlib.sha256("\n".join(f'{r["store_uuid"]}:{r["sha256"]}' for r in sorted(records,key=lambda r:r["store_uuid"])).encode()).hexdigest()
        if group["count"]!=len(records) or group["sha256"]!=digest:
            # Ambiguous recovery only: get the authoritative per-store commit
            # list rather than trusting an uploaded but uncommitted manifest.
            print("DB16_REGISTRY_CONFLICT_FALLBACK",name,flush=True)
            return list(pool.results())
        for record in records:
            sid=record["store_uuid"]
            if sid in seen or sid not in expected:
                raise ValueError("Duplicate or unplanned committed store")
            seen.add(sid)
            rows.append({"store_uuid":sid,"status":"completed","result":{"artifact":name,"sha256":record["sha256"]}})
    if seen!=expected or len(rows)!=plan["stores"]:
        raise ValueError("Compact DB registry roster incomplete")
    print("DB16_REGISTRY_COMPACT="+json.dumps({"groups":len(groups),"stores":len(rows)}),flush=True)
    return rows


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--plan",type=Path,default=ROOT/"data/frt-db-plan.json")
    p.add_argument("--artifacts",type=Path,default=ROOT/"data/db-artifacts")
    p.add_argument("--working-db",type=Path,default=ROOT/"data/db16/working.sqlite")
    p.add_argument("--report",type=Path,default=ROOT/"data/db16/report.json")
    args=p.parse_args()
    plan=json.loads(args.plan.read_text(encoding="utf-8"))
    from pool_identity import identity
    if plan["source_run_id"]!=identity(plan)[0]:
        raise ValueError("DB 16 provenance does not match verified workers")
    pool=DBTaskPool(plan=plan)
    status=pool.status()
    if any(int(status.get(k,0)) for k in ("pending","running","local_done","failed")):
        raise RuntimeError("DB 16 must not publish missing, failed or uncommitted store tasks")
    rows=artifact_registry(args.artifacts,pool,plan) if os.environ.get("FR_DB_COMPACT_REGISTRY")=="1" else list(pool.results())
    actual={row["store_uuid"] for row in rows}
    expected=set(plan["weights"])
    if len(rows)!=plan["stores"] or actual!=expected:
        raise RuntimeError(f"DB register incomplete: expected={len(expected)} actual={len(actual)} status={status} missing={sorted(expected-actual)[:20]} extra={sorted(actual-expected)[:20]}")
    outcome=merge_artifacts(args.artifacts,rows,args.working_db,plan)
    args.report.parent.mkdir(parents=True,exist_ok=True)
    args.report.write_text(json.dumps(outcome,ensure_ascii=False,indent=2),encoding="utf-8")
    print("FRT_DB16_VERIFIED_SINGLE_SQLITE="+json.dumps(outcome,ensure_ascii=False),flush=True)


if __name__=="__main__":
    main()
