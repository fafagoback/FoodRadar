"""Supply verified latest-batch delivery evidence to DB16, with no UE request.

Normal current-run builds reuse GitHub metadata. Only old/rebuild batches
without a retained projection read the immutable HF Feed ranges.
"""
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

from huggingface_hub import HfApi,hf_hub_download
from fr_db.delivery_projection import read_roster
from fr_db.recover_delivery_raw import recover
from fr_db.hf_index import RemoteRange,digest,read_index

ROOT=Path(__file__).resolve().parents[2]

def plan_delivery_artifact(current,batch,config):
    current=Path(current)
    path=current/"delivery-roster.json.zst"
    source=current/"delivery-identity.json"
    receipt=current/"raw-receipt.json"
    if not path.is_file() and not source.is_file():
        return None
    if not all(p.is_file() for p in (path,source,receipt)):
        raise ValueError("Incomplete verified delivery metadata artifact")
    run=os.getenv("FRT_DELIVERY_RAW_RUN","")
    if not run.isdecimal():
        raise ValueError("Missing delivery artifact run identity")
    identity=json.loads(source.read_text())
    raw=json.loads(receipt.read_text())
    if raw["batch_id"]!=batch or identity["batch_id"]!=batch or identity["raw_receipt_sha256"]!=digest(receipt):
        raise ValueError("Delivery artifact belongs to a different Raw batch")
    return {"run_id":run,"identity":identity,"roster_sha256":digest(path),
            "raw_manifest_sha256":raw["manifest_sha256"]}

def _check_points(roster,config):
    expected={p["id"]:(p["latitude"],p["longitude"]) for p in config["discovery_points"]}
    actual={p[0]:(p[1],p[2]) for p in roster["points"]}
    if len(expected)!=1558 or actual!=expected:
        raise ValueError("Delivery roster differs from original FRT exploration grid")
    return roster

def delivery_for_plan(plan):
    cfg=json.loads((ROOT/"config.json").read_text())
    batch=plan["batch_id"]
    ref=plan.get("delivery_artifact")
    if ref:
        with tempfile.TemporaryDirectory() as folder:
            args=["gh","run","download",ref["run_id"],"--repo",os.environ["GITHUB_REPOSITORY"],
                  "--name","fr-current-raw-metadata","--dir",folder]
            result=subprocess.run(args,capture_output=True,text=True)
            if result.returncode==0:
                root=Path(folder)
                path=root/"delivery-roster.json.zst"
                receipt=root/"raw-receipt.json"
                if digest(path)!=ref["roster_sha256"] or digest(receipt)!=ref["identity"]["raw_receipt_sha256"]:
                    raise ValueError("Delivery metadata artifact checksum mismatch")
                if ref["identity"]["batch_id"]!=batch or json.loads(receipt.read_text())["manifest_sha256"]!=ref["raw_manifest_sha256"]:
                    raise ValueError("Delivery artifact provenance mismatch")
                return _check_points(read_roster(path,ref["identity"]),cfg)
            # Expired artifact is recoverable from verified same-batch immutable Raw.
            print("FRT_DELIVERY_ARTIFACT_UNAVAILABLE: recovering verified Feed ranges",flush=True)
    repo=cfg["hf_repo_id"]
    token=os.getenv("HF_TOKEN")
    api=HfApi(token=token)
    rev=api.repo_info(repo,repo_type="dataset").sha
    def fetch(name):
        return Path(hf_hub_download(repo,name,repo_type="dataset",revision=rev,token=token))
    manifest_file=fetch("Raw/"+batch+"/manifest.json")
    manifest_hash=digest(manifest_file)
    expected=plan.get("direct_raw",{}).get(batch,{}).get("manifest",{}).get("sha256")
    if expected and manifest_hash!=expected:
        raise ValueError("Delivery Raw manifest differs from planned immutable source")
    raw=json.loads(manifest_file.read_text())
    ix=fetch(raw["index_path"])
    if digest(ix)!=raw["index_sha256"]:
        raise ValueError("Delivery Raw index checksum mismatch")
    with ix.open("rb") as stream:
        index=read_index(stream)
    run=plan["source_run_id"]
    sha=os.getenv("GITHUB_SHA","")
    if run!=os.getenv("GITHUB_RUN_ID"):
        sha=subprocess.check_output(["gh","api","repos/"+os.environ["GITHUB_REPOSITORY"]+"/actions/runs/"+run,"--jq",".head_sha"],text=True).strip()
    if not re.fullmatch(r"[0-9a-f]{40}",sha):
        raise ValueError("Missing recovery source commit")
    identity={"batch_id":batch,"source_run_id":run,"source_sha":sha,"raw_receipt_sha256":manifest_hash}
    reader=RemoteRange(repo,raw["archive_path"],token)
    reader.url=reader.url.replace("/resolve/main/","/resolve/"+rev+"/")
    return _check_points(recover(raw,index,cfg["discovery_points"],reader,identity),cfg)
