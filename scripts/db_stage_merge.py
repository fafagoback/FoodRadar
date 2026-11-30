"""17: verify the store-level outputs, then update the one canonical compact DB.

An invalid or absent prior checkpoint NEVER silently discards previous price
history. This job sends no UE requests and does not re-download the HF Raw body.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
from pathlib import Path

import zstandard as zstd

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from db_task_pool import DBTaskPool
from raw_io import DocumentSpool
from state_checkpoint import (restore_direct,new_direct,manifest_digest,
                              direct_contract_digest,save_direct,CACHE)
from compact_direct import MAX_BYTES
from pipeline import raw_manifest_should_replay

def read_verified_documents(result_folder, results):
    completed={r["store_uuid"]:r for r in results if r["status"]=="completed"}
    failed=[r["store_uuid"] for r in results if r["status"]=="failed"]
    consumed=set()
    spool=DocumentSpool()
    for path in sorted(result_folder.glob("db-worker-*/documents.jsonl.zst")):
        artifact=path.parent.name
        with path.open("rb") as compressed:
            with zstd.ZstdDecompressor().stream_reader(compressed) as reader:
                with io.TextIOWrapper(reader,encoding="utf-8") as lines:
                    for line in lines:
                        payload=line.encode("utf-8")
                        row=json.loads(line)
                        sid=row["store_uuid"]
                        expected=completed.get(sid)
                        # A failed job may have uploaded an uncommitted artifact.
                        # Only fenced rows listed by Supabase are eligible.
                        if expected is None or expected["result"]["artifact"]!=artifact:
                            continue
                        if (sid in consumed or
                            hashlib.sha256(payload).hexdigest()!=expected["result"]["sha256"]
                                or row["document"].get("store_uuid")!=sid):
                            raise ValueError("Duplicate or changed committed DB output")
                        consumed.add(sid)
                        spool.append(row["document"])
    if consumed!=set(completed):
        raise RuntimeError(f"DB worker output gap: {len(set(completed)-consumed)} stores")
    return spool,failed


def raw_records(config):
    from huggingface_hub import HfApi,hf_hub_download
    from concurrent.futures import ThreadPoolExecutor
    folder=config["hf_folder"].strip("/")
    api=HfApi(token=os.environ["HF_TOKEN"])
    paths=sorted(p for p in api.list_repo_files(repo_id=config["hf_repo_id"],repo_type="dataset")
                 if p.startswith(folder+"/") and p.endswith("/manifest.json"))
    def read(path):
        file=Path(hf_hub_download(config["hf_repo_id"],path,
                                  repo_type="dataset",token=os.environ["HF_TOKEN"]))
        data=file.read_bytes()
        return path,json.loads(data),hashlib.sha256(data).hexdigest()
    with ThreadPoolExecutor(max_workers=8) as ex:
        records=list(ex.map(read,paths))
    if config.get("hf_raw_retention_days")==60:
        # Mirror the canonical incremental-replay manifest history.
        # Retired Raw still contributes to checkpoint prefix provenance,
        # never requires downloading expired HTTP bodies again.
        from hf_retention import history_records
        records=history_records(api,records)
    return records


def replay_missing_raw_prefix(config, records, position, prefix, state):
    """Advance only verified missing HF Raw batches, never recrawl or skip prices.

    A prior Run may have uploaded a verified Raw batch but failed before its
    DB publisher. Replay exactly the missing batches and persist each durable
    prefix, then leave this Run's already-decoded worker outputs for stage 17.
    """
    from pipeline import restore_history
    folder = config["hf_folder"].strip("/")
    previous = state.meta.get("latest_batch", "")
    while any(raw_manifest_should_replay(meta, path, folder)
              for path, meta, _ in records[prefix:position]):
        old_prefix = prefix
        state.close()
        keys = ("FOODRADAR_PERSIST_REPLAY_PROGRESS", "FOODRADAR_REPLAY_ONE_BATCH")
        old_env = {key: os.environ.get(key) for key in keys}
        try:
            os.environ["FOODRADAR_PERSIST_REPLAY_PROGRESS"] = "1"
            os.environ["FOODRADAR_REPLAY_ONE_BATCH"] = "1"
            replayed_state = restore_history(config)
            replayed_state.close()
        finally:
            for key, value in old_env.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
        restored = restore_direct(records, config)
        if not restored or not old_prefix < restored[2] <= position:
            raise RuntimeError("Historical DB replay did not advance its verified prefix")
        state, previous, prefix = restored
        print("FOODRADAR_MISSING_RAW_BACKFILLED=" + json.dumps({
            "batch": previous, "old_prefix": old_prefix, "new_prefix": prefix,
            "target_position": position}), flush=True)
    # Non-replayable incomplete manifests require no DB mutation; the new
    # checkpoint's source digest will nevertheless include them in order.
    return state, previous, prefix


def build(batch,source_run,source_count,folder,*,pool=None,apply=True):
    pool=pool or DBTaskPool()
    status=pool.status()
    if any(int(status.get(k,0)) for k in ("pending","running","local_done")):
        raise RuntimeError("DB pool has unfinished tasks; cannot merge")
    completed=int(status.get("completed",0))
    failed=int(status.get("failed",0))
    if completed+failed!=source_count or completed==0:
        raise RuntimeError("DB task roster differs from the verified crawl")
    if failed*20>source_count:
        raise RuntimeError("Store failure rate exceeds 5%; preserve last DB")
    results=list(pool.results())
    if len(results)!=source_count:raise RuntimeError("Incomplete task result registry")
    spool,failed_ids=read_verified_documents(folder,results)
    if len(spool)!=completed or len(failed_ids)!=failed:
        raise RuntimeError("Verified DB document count mismatch")
    print("FOODRADAR_DB_STAGE_17_VERIFIED="+json.dumps({
        "batch":batch,"source_run":source_run,
        "verified_stores":completed,"failed_stores":failed}),flush=True)
    if not apply:
        spool.close()
        return
    config=json.loads((ROOT/"config.json").read_text(encoding="utf-8"))
    records=raw_records(config)
    folder_name=config["hf_folder"].strip("/")
    available=[i for i,(path,meta,sha) in enumerate(records)
               if raw_manifest_should_replay(meta,path,folder_name)]
    candidates=[i for i in available if records[i][1]["batch_id"]==batch]
    if len(candidates)!=1:
        raise ValueError("Requested DB batch has no unique verified HF Raw manifest")
    position=candidates[0]
    raw_meta=records[position][1]
    if len(raw_meta["stores"])!=source_count:
        raise RuntimeError("HF Raw store roster differs from DB task source")
    from menu_core import canonical_store_uuid
    raw_ids={canonical_store_uuid(s["store_uuid"],s["store_url"]) for s in raw_meta["stores"]}
    if len(raw_ids)!=source_count or raw_ids!={r["store_uuid"] for r in results}:
        raise RuntimeError("DB task identities differ from immutable HF Raw")
    restored=restore_direct(records,config)
    if restored:
        state,previous,prefix=restored
        if previous==batch:
            # Idempotent retry after a prior successful stage 17 or the
            # independent historical backfill; never append prices twice.
            if prefix!=position+1:
                state.close()
                spool.close()
                raise RuntimeError("Existing same-batch checkpoint provenance mismatch")
            print("FOODRADAR_DB_STAGE_ALREADY_CURRENT="+json.dumps({
                "batch":batch,"checkpoint_prefix":prefix}),flush=True)
            state.close()
            spool.close()
            return
        if previous>batch:
            state.close()
            spool.close()
            raise RuntimeError("A newer durable batch is already published")
        if position < prefix:
            state.close()
            spool.close()
            raise RuntimeError("New DB batch predates durable checkpoint")
        if position > prefix:
            state,previous,prefix = replay_missing_raw_prefix(
                config, records, position, prefix, state)
        if any(raw_manifest_should_replay(meta,path,folder_name)
               for path,meta,_ in records[prefix:position]):
            state.close()
            spool.close()
            raise RuntimeError("Historical raw manifests remain unprocessed")
    else:
        if available[0]!=position:
            raise RuntimeError(
                "No compatible historical DB checkpoint. Complete the pending "
                "offline backfill before applying this newer batch.")
        state=new_direct()
    prefix_count=position+1
    completed_prefix=sum(i<prefix_count for i in available)
    try:
        state.apply_batch(spool,batch,failed_ids)
        state.meta["latest_raw_completeness"]=(
            "partial_verified" if failed_ids or raw_meta.get("complete") is not True
            else "complete")
        state.meta["latest_unverified_store_uuids"]=json.dumps(
            failed_ids,ensure_ascii=False)
        if config.get("hf_raw_retention_days")!=60:
            raise ValueError("FR/FRT DB history must retain exactly 60 days")
        from price_retention import prune_price_history
        prune_price_history(state)
        from storage_lifecycle import prune_expired_entities
        prune_expired_entities(state)
        state.refresh_weekly(batch)
        state.meta.update(raw_source=f"{folder_name}/",
                          raw_snapshot_count=str(completed_prefix))
        state.flush()
        # Optimize the shared canonical dictionary/state BEFORE any sharding,
        # then persist the selected compact representation on every future batch.
        # A 60-day price observation or any store/product identity is never lost.
        from storage_policy import optimize_collection
        storage_proof=optimize_collection(state)
        if any(p.path.stat().st_size>=MAX_BYTES for p in state.parts):
            state=state.rebuild_partitions(CACHE)
            storage_proof.extend(optimize_collection(state))
        index={"repo_id":config["hf_repo_id"],"folder":folder_name,
               "batch_id":batch,"manifest_count":prefix_count,
               "verified_batches":completed_prefix,
               "manifest_digest":manifest_digest(records[:prefix_count]),
               "contract_digest":direct_contract_digest(),
               "retention_days":60,
               "retention_cutoff":state.meta["price_history_cutoff"]}
        out=ROOT/"data"/batch
        out.mkdir(parents=True,exist_ok=True)
        path=out/"raw-manifest-index.json"
        path.write_text(json.dumps(index,ensure_ascii=False),encoding="utf-8")
        # The new write path already proved byte-exact smaller physical
        # checkpoint files and saved a marker. save_direct verifies them
        # once more without doing duplicate costly candidate benchmarking.
        save_direct(state,path,optimize=True)
        print("FOODRADAR_CANONICAL_STORAGE_POLICY="+json.dumps({
            "format":"compact-v4-normalized","batch":batch,
            "stores":len(state.lookup),
            "shared_product_definitions":sum(len(p.templates.pool) for p in state.parts),
            "state_bytes":sum(p.path.stat().st_size for p in state.parts),
            "parts":[p.path.stat().st_size for p in state.parts],
            "history_retention_days":60,
            "physical_choices":storage_proof
        },ensure_ascii=False),flush=True)
        # Persist independently of the website builder: failure after this
        # point must not reprocess the verified batch.
        from huggingface_hub import HfApi
        from hf_retention import persist
        persist(HfApi(token=os.environ["HF_TOKEN"]))
        print("FOODRADAR_DB_STAGE_17_DURABLE="+json.dumps({
            "batch":batch,"prefix":prefix_count,
            **state.metrics()}),flush=True)
    finally:
        state.close()
        spool.close()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--source-run-id",required=True)
    parser.add_argument("--batch-id",required=True)
    parser.add_argument("--verify-only",action="store_true")
    args=parser.parse_args()
    plan=json.loads((ROOT/"data"/"db-stage-plan.json").read_text(encoding="utf-8"))
    if plan["source_run_id"]!=args.source_run_id or plan.get("batch_id")!=args.batch_id:
        raise ValueError("Raw batch or source run differs from validated stage 00")
    result_folder=ROOT/"data"/"db-artifacts"
    build(args.batch_id,args.source_run_id,plan["stores"],
          result_folder,apply=not args.verify_only)


if __name__=="__main__":
    main()
