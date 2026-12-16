"""Plan HF Raw bootstrap/incremental batches and seed one store per DB task.

The Supabase pool holds only store UUIDs and immutable input provenance.
All 15 workers share one priority-ordered store task pool; no worker owns an input partition.
"""
from __future__ import annotations
import argparse
import json
import os
import re
import sys
from pathlib import Path
from huggingface_hub import HfApi, hf_hub_download
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from hf_index import digest,upload_verified
from raw_store_input import manifest_tasks,evidence_paths
from dynamic_input import roster_digest,load_raw_index,INPUT_ROOT,local_file
import shutil

def local_descriptor(path,remote,relative):
    # HF snapshots contain relative symlinks to cache blobs. Resolve the source
    # before hard-linking: linking the symlink itself creates a dangling link.
    path=Path(path).resolve(strict=True)
    if not path.is_file():raise ValueError("Source is not a regular file")
    target=INPUT_ROOT/relative
    target.parent.mkdir(parents=True,exist_ok=True)
    if target.is_symlink():target.unlink()
    if path!=target.resolve():
        if not target.exists():
            try:os.link(path,target)
            except OSError:shutil.copyfile(path,target)
        elif not target.is_file():
            raise ValueError("Invalid existing Artifact input")
    return {"path":remote,"bytes":target.stat().st_size,"sha256":digest(target),"local":str(relative)}

def stage_historical(repo,token,item,relative):
    if item.get("local"):
        local_file(item)
        return item
    file=hf_hub_download(repo,item["path"],repo_type="dataset",token=token)
    result=local_descriptor(file,item["path"],relative)
    if result["sha256"]!=item["sha256"] or (item.get("bytes") is not None and result["bytes"]!=item["bytes"]):
        raise ValueError("Historical source checksum/size mismatch")
    return result
from datetime import datetime,timezone
from db_task_pool import DBTaskPool
from pipeline import raw_manifest_should_replay

BATCH = re.compile(r"\d{14}$")
RECEIPT = "State/current/receipt.json"


def migrate_legacy(api,repo,token):
    if not api.file_exists(repo,"State/current/manifest.json",repo_type="dataset"):
        if api.file_exists(repo,"State/retired-raw-index.json",repo_type="dataset"):
            raise ValueError("Retired Raw has no verified checkpoint")
        if api.file_exists(repo,"DB/current.json",repo_type="dataset"):
            raise ValueError("Published DB has no usable history State")
        return None
    # One-time migration from FR's existing verified SQLite checkpoint.
    from hf_retention import restore
    from state_checkpoint import restore_direct
    from state_pack import write_collection_pack
    sys.path.insert(0,str(ROOT/"scripts"))
    from db_stage_merge import raw_records
    config=json.loads((ROOT/"config.json").read_text())
    restore(api)
    restored=restore_direct(raw_records(config),config)
    if restored is None:
        raise ValueError("Existing State failed verification; refusing history loss")
    state,batch,_=restored
    directory=INPUT_ROOT/"history"/"prior"
    directory.mkdir(parents=True,exist_ok=True)
    pack,index=directory/"stores.pack.zst",directory/"stores.index.json.zst"
    try:
        summary=write_collection_pack(state,pack,index)
    finally:state.close()
    prefix=f"Stage/db/{os.environ['GITHUB_RUN_ID']}/prior"
    return {"format":"frt-incremental-state-v1","batch_id":batch,"legacy_migrated":True,
            "metadata":summary["metadata"],"batches":summary["batches"],
            "state":{"pack":local_descriptor(pack,prefix+"/stores.pack.zst","history/prior/stores.pack.zst"),
                     "index":local_descriptor(index,prefix+"/stores.index.json.zst","history/prior/stores.index.json.zst")}}

def read_current(api, repo, token):
    if not api.file_exists(repo, RECEIPT, repo_type="dataset"):
        return migrate_legacy(api,repo,token)
    file = hf_hub_download(repo, RECEIPT, repo_type="dataset", token=token)
    current = json.loads(Path(file).read_text(encoding="utf-8"))
    if (current.get("format") != "frt-incremental-state-v1"
            or not BATCH.fullmatch(str(current.get("batch_id", "")))
            or not isinstance(current.get("batches"), list)):
        raise ValueError("Invalid remote incremental provenance; refusing history loss")
    # The published serving SQLite and historical State must identify the same release.
    live=hf_hub_download(repo,"DB/current.json",repo_type="dataset",token=token)
    pointer=json.loads(Path(live).read_text())
    if pointer.get("batch")!=current["batch_id"] or pointer.get("sha256")!=current.get("db",{}).get("sha256"):
        raise ValueError("Published DB and historical State do not match")
    return current


def select_batches(manifest_paths, previous=None, through_batch=None):
    batches = sorted({
        path.split("/")[1] for path in manifest_paths
        if re.fullmatch(r"Raw/\d{14}/manifest\.json", path)
    })
    if not batches and not previous:
        raise RuntimeError("HF Raw has no immutable manifests")
    if through_batch and not BATCH.fullmatch(through_batch):
        raise ValueError("Invalid historical bootstrap cutoff")
    if previous:
        last = previous["batch_id"]
        if through_batch and through_batch < last:
            raise ValueError("Requested cutoff predates active HF state")
        batches = [batch for batch in batches if batch > last]
    if through_batch:
        batches = [batch for batch in batches if batch <= through_batch]
    return batches


def plan(mode, through_batch, target, rebuild=False):
    from pool_identity import identity
    pool_run,pool_attempt=identity()
    if os.environ.get("FR_POOL_RESUME_RUN") or int(os.environ.get("GITHUB_RUN_ATTEMPT","1"))>1:
        status=DBTaskPool(plan={"pool_run_id":pool_run,"pool_attempt":pool_attempt}).status()
        if sum(int(status.get(k,0)) for k in ("pending","running","local_done","completed","failed")):
            raise RuntimeError("Existing DB pool requires its original immutable plan Artifact; refusing to recalculate")
    config = json.loads((ROOT / "config.json").read_text(encoding="utf-8"))
    repo, token = config["hf_repo_id"], os.environ.get("HF_TOKEN")
    api = HfApi(token=token)
    previous = read_current(api, repo, token)
    if mode == "bootstrap" and previous:
        raise RuntimeError("Cannot discard existing incrementally published state")
    if mode == "incremental" and not previous:
        raise RuntimeError("No active prior store state; bootstrap from HF Raw is required")
    current=INPUT_ROOT/"current"
    current_meta=json.loads((current/"raw-receipt.json").read_text()) if (current/"raw-receipt.json").is_file() else None
    if current_meta and through_batch!=current_meta["batch_id"]:
        raise ValueError("Current Raw artifact batch differs from requested cutoff")
    paths=list(api.list_repo_files(repo,repo_type="dataset"))
    if current_meta:paths.append("Raw/"+current_meta["batch_id"]+"/manifest.json")
    selected=select_batches(paths,previous,through_batch)
    (INPUT_ROOT/"history").mkdir(parents=True,exist_ok=True)
    (INPUT_ROOT/"history"/"prepared.json").write_text("{}")
    # Stream manifests independently; never retain all national manifests in RAM.
    if rebuild:
        if not previous:raise RuntimeError("No verified State to rebuild")
        selected=[]
    verified=[]
    weights,rosters={},{}
    direct_raw={}
    discovery_starts={}
    legacy_batches=[]
    for batch in selected:
        path=f"Raw/{batch}/manifest.json"
        is_current=bool(current_meta and batch==current_meta["batch_id"])
        if is_current:
            manifest_file=local_file({"local":"current/manifest.json","sha256":current_meta["manifest_sha256"]})
        else:
            manifest_file=Path(hf_hub_download(repo,path,repo_type="dataset",token=token))
        manifest=json.loads(manifest_file.read_text())
        if not raw_manifest_should_replay(manifest,path,"Raw"):continue
        if manifest.get("batch_id")!=batch or not manifest.get("archive_sha256"):
            raise ValueError("Invalid HF Raw manifest identity")
        if manifest.get("format")=="foodradar-immutable-http-body-v2":
            prefix="current" if is_current else "history/raw/"+batch
            manifest_desc=local_descriptor(manifest_file,path,prefix+"/manifest.json")
            index_desc={"path":manifest["index_path"],"sha256":manifest["index_sha256"]}
            frames_desc={"path":manifest["archive_path"],"sha256":manifest["frames_sha256"]}
            if is_current:
                index_desc.update(local="current/capture.index.json.zst")
                local_file(index_desc)
                if current_meta["frames_sha256"]!=frames_desc["sha256"] or current_meta["index_sha256"]!=index_desc["sha256"]:
                    raise ValueError("Raw publication receipt differs")
                frames_desc.update(local="current/capture.frames.zst",bytes=current_meta["frames_bytes"])
            else:
                index_desc=stage_historical(repo,token,index_desc,prefix+"/capture.index.json.zst")
                frames_desc=stage_historical(repo,token,frames_desc,prefix+"/capture.frames.zst")
            direct_raw[batch]={"manifest":manifest_desc,"format":"foodradar-raw-index-v2","batch_id":batch,
                               "frames":frames_desc,"index":index_desc}
        else:
            legacy_batches.append(batch)
        if manifest.get("crawl_scope"):
            direct_raw[batch]["scoped"] = True
        discovery_starts[batch]=manifest.get("discovery_started_at")
        tasks,_=manifest_tasks(manifest)
        rosters[batch]=set(tasks)
        verified.append(batch)
        for sid,task in tasks.items():
            weight=sum(max(1,int(row.get("catalog_item_occurrences") or 0))
                       +8*len(evidence_paths(row)) for row in task["captures"])
            weights[sid]=weights.get(sid,0)+max(1,weight)
        del manifest,tasks,_
    selected=verified
    active=bool(selected or (previous and (rebuild or previous.get("legacy_migrated"))))
    run_id = pool_run
    if not run_id.isdecimal():
        raise ValueError("Invalid workflow identity")
    output = {"format":"frt-db-plan-v1", "source_run_id":run_id,"pool_run_id":pool_run,"pool_attempt":pool_attempt,
              "selected_batches":selected, "direct_raw":direct_raw, "legacy_batches":legacy_batches,
              "discovery_started_at":discovery_starts.get(selected[-1]) if selected else (previous or {}).get("metadata",{}).get("discovery_started_at"),
              "previous":previous,
              "batch_id":selected[-1] if selected else (previous or {}).get("batch_id"),
              "repo":repo}
    if active:
        # Same-run verified exploration projection stays in the existing Git artifact.
        # Workers need no new delivery data; DB16 alone reads this reference.
        if config.get("project")=="frt" and config.get("serving_format")=="v10":
            from fr_db.serving_delivery import plan_delivery_artifact
            reference=plan_delivery_artifact(current,output["batch_id"],config)
            if reference is not None:
                output["delivery_artifact"]=reference
        if previous:
            from state_pack import read_index as read_state_index
            for key,filename in (("pack","stores.pack.zst"),("index","stores.index.json.zst")):
                previous["state"][key]=stage_historical(repo,token,previous["state"][key],"history/prior/"+filename)
            old=read_state_index(local_file(previous["state"]["index"]).read_bytes())
            rosters["prior"] = set(old)
            for sid, frame in old.items():
                weights[sid] = weights.get(sid, 0) + max(1, int(frame[1]) // 1024)
        if not weights:raise ValueError("Empty verified store roster")
        output.update({"weights":weights,"stores":len(weights),
                       "retention_at":datetime.now(timezone.utc).isoformat(),
                       "batch_stores":{b:len(rosters[b]) for b in selected},
                       "source_rosters":{source:roster_digest(ids) for source,ids in rosters.items()}})
        print("FR_DYNAMIC_STORE_ROSTER="+json.dumps({"stores":len(weights)}),flush=True)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
    if location := os.environ.get("GITHUB_OUTPUT"):
        with Path(location).open("a", encoding="utf-8") as stream:
            stream.write("active=" + ("true" if active else "false") + "\n")
            stream.write("needs_raw_index=" + ("true" if legacy_batches else "false") + "\n")
            stream.write("matrix=" + json.dumps({"include":[{"batch":batch} for batch in (legacy_batches or ["prior"])]}) + "\n")
            stream.write("batch_id=" + str(output["batch_id"]) + "\n")
    print("FRT_DB_HF_RAW_PLAN="+json.dumps({"selected_batches":selected,
             "prior_state":bool(previous),"source_run":run_id},ensure_ascii=False),flush=True)
    return output


def seed(target, receipts_dir):
    planned = json.loads(Path(target).read_text(encoding="utf-8"))
    batches = planned["selected_batches"]
    repo = planned["repo"]
    token = os.environ.get("HF_TOKEN")
    run_id = planned["source_run_id"]
    from pool_identity import identity
    pool_run,_=identity(planned)
    if run_id!=pool_run or not planned.get("weights"):
        raise ValueError("DB seeding source mismatch")
    weights=planned["weights"]
    if len(weights)!=planned["stores"]:raise ValueError("Invalid store roster")
    staged={}
    direct_raw=planned.get("direct_raw") or {}
    for source in batches:
        if source in direct_raw:
            receipt=direct_raw[source]
        else:
            file=Path(receipts_dir)/("frt-hf-index-"+source)/"receipt.json"
            receipt=json.loads(file.read_text())
        load_raw_index(planned,source,receipt)
        staged[source]=receipt
    planned["staged"]=staged
    Path(target).write_text(json.dumps(planned,ensure_ascii=False),encoding="utf-8")
    pool = DBTaskPool(plan=planned)
    status=pool.status()
    existing=sum(int(status.get(k,0)) for k in ("pending","running","local_done","completed","failed"))
    if existing==0 and os.environ.get("FR_DB_FRESH_ONLY")=="1":
        pool.purge()
    ordered = sorted(weights,key=lambda sid:(-weights[sid],sid))
    counter = 0
    for start in range(0, len(ordered), 1000):
        group = ordered[start:start+1000]
        rows = [{"store_uuid":sid,
                 "source":{"artifact":f"fr-shared-{run_id}",
                           "source_run_id":run_id,"batch_id":planned["batch_id"]},
                 "priority":min(2147483647,max(1,int(weights[sid])))} for sid in group]
        result = pool.command("seed", rows=rows)
        added = int(result["inserted"])
        if not 0<=added<=len(rows):
            raise RuntimeError("Invalid DB pool seed response")
        counter += added
    status = pool.status()
    if sum(int(status.get(k,0)) for k in ("pending","running","local_done","completed","failed"))!=len(weights):
        raise RuntimeError("Supabase task pool did not retain complete assigned roster")
    print("FRT_VERIFIED_STORE_TASK_POOL="+json.dumps({
        "stores":counter,"batches":batches,"prior_state":bool(planned.get("previous"))}),flush=True)
    return planned


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["plan","seed"])
    p.add_argument("--mode", choices=["auto","bootstrap","incremental"], default="auto")
    p.add_argument("--through-batch")
    p.add_argument("--plan", type=Path, default=ROOT/"data/frt-db-plan.json")
    p.add_argument("--receipts", type=Path, default=ROOT/"data/frt-index-receipts")
    p.add_argument("--rebuild",action="store_true")
    a = p.parse_args()
    if a.action == "plan":
        plan(a.mode, a.through_batch, a.plan,a.rebuild)
    else:
        seed(a.plan, a.receipts)
