"""Atomically activate one verified Gemini SQLite and its incremental state.

Immutable data are uploaded/verified first. DB/current.json and
State/current/receipt.json advance together under an HF revision lease.
"""
from __future__ import annotations
import argparse
import io
import json
import os
import sys
from pathlib import Path
from huggingface_hub import HfApi, CommitOperationAdd, hf_hub_download

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/"src/fr_db"),str(ROOT/"src"),str(ROOT/"scripts")]
from hf_index import upload_verified, digest
from publish_relational_overlay_v9 import verify_public_range, REPO
from fr_db.serving_release import validate_serving, permitted_transition, require_v10_readers

DB_CURRENT="DB/current.json"
DB_PREVIEW="DB/preview.json"
STATE_CURRENT="State/current/receipt.json"


def read_pointer(api, name, revision):
    if not api.file_exists(REPO,name,repo_type="dataset",revision=revision):
        return None
    path=hf_hub_download(REPO,name,repo_type="dataset",revision=revision,token=api.token)
    return json.loads(Path(path).read_text(encoding="utf-8"))


def require_matching_release(meta, receipt):
    if receipt.get("format")!="frt-incremental-state-v1":
        raise ValueError("Invalid incremental state format")
    if receipt.get("batch_id")!=meta["batch"] or receipt.get("db",{}).get("sha256")!=meta["sha256"]:
        raise ValueError("State sidecar does not belong to this exact SQLite")
    if receipt["db"]["path"]!=meta["path"] or receipt["db"]["size"]!=meta["size"]:
        raise ValueError("SQLite path/size differs from state provenance")
    if receipt["retention_days"]!=60:
        raise ValueError("FRT price history must retain 60 days")
    for name,entry in receipt.get("state",{}).items():
        if name not in ("pack","index") or not entry.get("path","").startswith(
            "State/versions/"+meta["batch"]+"/"):
            raise ValueError("Invalid immutable state sidecar path")
        if len(entry.get("sha256",""))!=64 or entry.get("bytes",0)<=0:
            raise ValueError("Missing state sidecar integrity proof")


def publish(directory,api=None):
    directory=Path(directory)
    api=api or HfApi(token=os.environ["HF_TOKEN"])
    if api.repo_info(repo_id=REPO,repo_type="dataset").private:
        raise ValueError("Serving dataset must be public for website HTTP Range")
    local_db=directory/"relational-release.db"
    meta=validate_serving(local_db)
    state_dir=directory/"state"
    receipt=json.loads((state_dir/"receipt.json").read_text(encoding="utf-8"))
    require_matching_release(meta,receipt)
    # Check migration compatibility before uploading; recheck under the final lease.
    revision=api.repo_info(repo_id=REPO,repo_type="dataset",revision="main").sha
    current=read_pointer(api,DB_CURRENT,revision)
    if current and not permitted_transition(current,meta):
        raise ValueError("Refuse incompatible DB format or older batch")
    if meta["format"]=="foodradar-relational-overlay-v10" and (not current or current["format"]!=meta["format"]):
        require_v10_readers(meta)
    output=[]
    for key,filename in (("pack","stores.pack.zst"),("index","stores.index.json.zst")):
        path=state_dir/filename
        expect=receipt["state"][key]
        if digest(path)!=expect["sha256"] or path.stat().st_size!=expect["bytes"]:
            raise ValueError("Derived state pack changed after verification")
        output.append(upload_verified(api,REPO,expect["path"],path))
    output.append(upload_verified(api,REPO,meta["path"],local_db))
    # Confirm actual production URL serves a valid SQLite Range before pointer switch.
    verify_public_range(meta)
    revision=api.repo_info(repo_id=REPO,repo_type="dataset",revision="main").sha
    current=read_pointer(api,DB_CURRENT,revision)
    prior_state=read_pointer(api,STATE_CURRENT,revision)
    if current and not permitted_transition(current,meta):
        raise ValueError("Refuse to downgrade an existing published serving SQLite")
    if prior_state and prior_state.get("batch_id","")>meta["batch"]:
        raise ValueError("Refuse to roll back the persisted incremental history")
    if current==meta and prior_state==receipt:
        print("FRT_SQLITE_AND_STATE_ALREADY_CURRENT="+meta["batch"],flush=True)
        return {"db":meta,"state":receipt["state"],"uploaded":output,"idempotent":True}
    if meta["format"]=="foodradar-relational-overlay-v10" and (not current or current["format"]!=meta["format"]):
        require_v10_readers(meta)
    db_bytes=json.dumps(meta,ensure_ascii=False,sort_keys=True,indent=2).encode()
    state_bytes=json.dumps(receipt,ensure_ascii=False,sort_keys=True,indent=2).encode()
    ops=[CommitOperationAdd(path_in_repo=name,path_or_fileobj=io.BytesIO(value))
         for name,value in ((DB_CURRENT,db_bytes),(DB_PREVIEW,db_bytes),
                            (STATE_CURRENT,state_bytes))]
    api.create_commit(REPO,repo_type="dataset",revision="main",parent_commit=revision,
                      operations=ops,commit_message="Activate FRT single SQLite and exact incremental state "+meta["batch"])
    current_revision=api.repo_info(repo_id=REPO,repo_type="dataset",revision="main").sha
    if read_pointer(api,DB_CURRENT,current_revision)!=meta or read_pointer(api,STATE_CURRENT,current_revision)!=receipt:
        raise RuntimeError("HF atomic DB/state pointer verification failed")
    report={"db":meta,"state":receipt["state"],"uploaded":output,
            "version":current_revision,"idempotent":False}
    print("FRT_ATOMIC_SINGLE_SQLITE_ACTIVATED="+json.dumps(report,ensure_ascii=False),flush=True)
    return report


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--release",type=Path,required=True)
    parser.add_argument("--report",type=Path,required=True)
    args=parser.parse_args()
    result=publish(args.release)
    args.report.parent.mkdir(parents=True,exist_ok=True)
    args.report.write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding="utf-8")
