"""Build candidate from a pinned, verified production State without changing HF.

One local temporary CompactStore reconstructs exact State; baseline is the
published V9 of the same batch. No crawl, queue, release or HF write.
"""
import argparse
import csv
import hashlib
import json
import os
import resource
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

from huggingface_hub import HfApi, hf_hub_download
import requests

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db"),str(ROOT/"scripts")]
from compact_direct import CompactStore, open_collection
from state_pack import read_index, load_shop
from hf_index import digest, RemoteRange
from publish_release import require_matching_release
from fr_db.delivery_projection import write_roster
from fr_db.recover_delivery_raw import recover
from build_serving_db import build_serving_db
from discovery_evidence import read_manifest, manifest_digest
from fr_db.delivery_projection import project_verified_discovery
from fr_db.hf_index import read_index as read_raw_index

REPO="hub-google/Foodradar-TW"

def log(key,obj):
    print(key+"="+json.dumps(obj,ensure_ascii=False,sort_keys=True),flush=True)

def checked(path,entry):
    if path.stat().st_size!=entry.get("bytes",entry.get("size")) or digest(path)!=entry["sha256"]:
        raise ValueError("Immutable source size/SHA mismatch: "+str(path))
    return path

def main(out,seed):
    out.mkdir(parents=True,exist_ok=False)
    started=time.monotonic()
    token=os.environ.get("HF_TOKEN")
    api=HfApi(token=token)
    rev=api.repo_info(REPO,repo_type="dataset").sha
    def fetch(path):
        return Path(hf_hub_download(REPO,path,repo_type="dataset",revision=rev,token=token))
    pointer=json.loads(fetch("DB/current.json").read_text())
    receipt=json.loads(fetch("State/current/receipt.json").read_text())
    require_matching_release(pointer,receipt)
    if pointer["format"]!="foodradar-relational-overlay-v9":
        raise ValueError("Candidate baseline must be published V9")
    batch=pointer["batch"]
    log("V10_PINNED_SOURCE",{"revision":rev,"batch":batch,"db":pointer,"source_run_id":receipt["source_run_id"]})
    (out/"baseline-pointer.json").write_text(json.dumps(pointer,indent=2))
    baseline=checked(fetch(pointer["path"]),pointer)
    prefix="Raw/"+batch
    raw_manifest_file=fetch(prefix+"/manifest.json")
    raw=json.loads(raw_manifest_file.read_text())
    idxfile=fetch(raw["index_path"])
    if digest(idxfile)!=raw["index_sha256"]:
        raise ValueError("Raw index checksum mismatch")
    with idxfile.open("rb") as fp:
        index=read_raw_index(fp)
    with seed.open(newline="",encoding="utf-8-sig") as stream:
        points=[{"id":str(int(r["id"])),"latitude":float(r["latitude"]),
                 "longitude":float(r["longitude"]),"county":r["county"]} for r in csv.DictReader(stream)]
    if len(points)!=1558:
        raise ValueError("Expected original 1558 UE coordinates")
    # Source run identifies published State, not necessarily the original crawler.
    run=str(receipt["source_run_id"])
    ghrepo=os.environ["GITHUB_REPOSITORY"]
    ghheaders={"Authorization":"Bearer "+os.environ["GH_TOKEN"],"Accept":"application/vnd.github+json"}
    gh=requests.get(f"https://api.github.com/repos/{ghrepo}/actions/runs/{run}",headers=ghheaders,timeout=30)
    gh.raise_for_status()
    source_sha=gh.json()["head_sha"]
    identity={"batch_id":batch,"source_run_id":run,"source_sha":source_sha,
              "raw_receipt_sha256":digest(raw_manifest_file)}
    # Use original artifact if available and verified against exact same Raw.
    # Otherwise derive explicitly labelled historical evidence from Raw.
    roster=None
    discovery=out/"original-feed"/"discovery.json"
    artifacts=requests.get(f"https://api.github.com/repos/{ghrepo}/actions/runs/{run}/artifacts",
                           params={"per_page":100},headers=ghheaders,timeout=30)
    if artifacts.ok:
        feed=[a for a in artifacts.json().get("artifacts",[]) if not a["expired"]
              and a["name"].startswith("foodradar-shared-feed-")]
        if len(feed)==1:
            subprocess.run(["gh","run","download",run,"--repo",ghrepo,"--name",feed[0]["name"],
                            "--dir",str(discovery.parent)],check=True)
    if discovery.is_file():
        shared=read_manifest(discovery)
        if shared["run_id"]!=run or shared["source_sha"]!=source_sha:
            raise ValueError("Original discovery artifact run mismatch")
        if ({s["store_uuid"] for s in shared["stores"]}=={s["store_uuid"] for s in raw["stores"]}
                and shared["raw_checksums"]=={k:v for k,v in raw["responses"].items() if k.startswith("feed/")}
                and shared["feed_pages"]==raw["feed_pages"]
                and shared["discovery_coverage"]["plan"]==points):
            roster=project_verified_discovery(shared,{s["store_uuid"]:s for s in shared["stores"]},
                    {**identity,"source_run_id":shared["run_id"],"source_sha":shared["source_sha"],
                    "discovery_sha256":manifest_digest(discovery,shared)})
    if roster is None:
        # Immutable path and expected complete index. Pin HF revision explicitly.
        reader=RemoteRange(REPO,raw["archive_path"],token)
        reader.url=reader.url.replace("/resolve/main/","/resolve/"+rev+"/")
        roster=recover(raw,index,points,reader,identity)
    write_roster(out/"delivery-roster.json.zst",roster)
    (out/"delivery-identity.json").write_text(json.dumps(roster["source"],indent=2))
    log("V10_DELIVERY_VERIFIED",{"points":len(roster["points"]),"source":roster["source"],
                                 "memberships":sum(len(p[3]) for p in roster["points"])})
    del index,raw
    pack=checked(fetch(receipt["state"]["pack"]["path"]),receipt["state"]["pack"])
    ix=checked(fetch(receipt["state"]["index"]["path"]),receipt["state"]["index"])
    state_index=read_index(ix.read_bytes())
    working=out/"working.sqlite"
    part=CompactStore(working,empty=True)
    restored=0
    try:
        with pack.open("rb") as fp:
            def read(a,n):
                fp.seek(a)
                return fp.read(n)
            for sid in sorted(state_index):
                shop=load_shop(sid,state_index,read)
                part.put_shop(*shop)
                restored+=1
                if restored%1000==0:
                    part.flush()
                    log("V10_STATE_RESTORE",{"stores":restored,"total":len(state_index),"seconds":round(time.monotonic()-started,1)})
        part.set_globals(receipt["metadata"],receipt["batches"])
        part.flush()
        if part.conn.execute("PRAGMA integrity_check").fetchone()[0]!="ok":
            raise ValueError("Restored State integrity check failed")
    finally:
        part.close()
    state=open_collection([working])
    try:
        counts=state.stats()
        if counts["stores"]!=pointer["counts"]["stores"] or counts["products"]!=pointer["counts"]["links"] or counts["observations"]!=pointer["counts"]["observations"]:
            raise ValueError("State inventory differs from published V9")
        log("V10_BUILD_START",counts)
        build_start=time.monotonic()
        report=build_serving_db(state,out/"catalog.db",serving_format="v10",
                      delivery_roster=roster,delivery_identity=roster["source"])
    finally:
        state.close()
    candidate=out/"catalog.db"
    report.update(batch=batch,sha256=digest(candidate),baseline_bytes=baseline.stat().st_size,
                  build_seconds=round(time.monotonic()-build_start,2),
                  elapsed_seconds=round(time.monotonic()-started,2),
                  peak_memory_mib=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,1))
    # No release pointer and no upload unless semantic parity and browser checks pass.
    with sqlite3.connect(baseline) as v9,sqlite3.connect(candidate) as v10:
        for table in ("relational_stores","relational_prices"):
            a=v9.execute(f"SELECT * FROM {table} ORDER BY id")
            b=v10.execute(f"SELECT * FROM {table} ORDER BY id")
            while True:
                x,y=a.fetchmany(10000),b.fetchmany(10000)
                if x!=y:raise ValueError("V9/V10 normalized master mismatch: "+table)
                if not x:break
        meta={k:json.loads(v) for k,v in v10.execute("SELECT key,value FROM relational_meta")}
        for k in ("stores","links","observations","searchable_links","prices","definitions"):
            if meta["counts"][k]!=pointer["counts"][k]:
                raise ValueError("V9/V10 inventory mismatch: "+k)
        report["payload_bytes_by_table"]={t:v10.execute(f"SELECT COALESCE(SUM(length(payload)),0) FROM {t}").fetchone()[0]
                        for t in ("relational_frontend_index","dictionary","uuid_chunks","shop_chunks","history_chunks")}
        report["product_group_bytes"]={g:v10.execute("SELECT COALESCE(SUM(length(payload)),0) FROM relational_frontend_index WHERE key LIKE ?",("products:"+g+":%",)).fetchone()[0]
                                      for g in ("deal","promo","new","normal")}
    report["master_rows_and_inventory_equal"]=True
    (out/"report.json").write_text(json.dumps(report,indent=2,ensure_ascii=False))
    from fr_db.v10_parity import compare_indexes
    parity=compare_indexes(baseline,candidate)
    report["index_parity"]=parity
    (out/"report.json").write_text(json.dumps(report,indent=2,ensure_ascii=False))
    # Link the immutable baseline for local browser/SQL parity checks.
    (out/"baseline.db").symlink_to(baseline.resolve())
    working.unlink()
    log("V10_CANDIDATE_BUILT",report)

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--seed",type=Path,required=True)
    a=p.parse_args()
    main(a.output,a.seed)
