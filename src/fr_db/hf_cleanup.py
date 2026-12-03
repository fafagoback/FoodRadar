"""Post-deployment cleanup: retain one live .db, immutable Raw <=60 days.

Never delete the active SQLite, current incremental state, or unexpired Raw.
Delete only this completed run's temporary HF derived Raw indexing outputs.
"""
from __future__ import annotations
import argparse
import json
import os
import re
from datetime import datetime,timedelta,timezone
from pathlib import Path
from urllib.request import Request,urlopen
from huggingface_hub import HfApi,CommitOperationDelete,hf_hub_download

REPO=json.loads((Path(__file__).resolve().parents[2]/"config.json").read_text())["hf_repo_id"]
TW=timezone(timedelta(hours=8))
RAW_FILE=re.compile(r"Raw/(\d{14})/.+")
STATE_VERSION=re.compile(r"State/versions/(\d{14})/.+")
SQLITE=re.compile(r".*\.db$")
POINTER="DB/current.json"
STATE_POINTER="State/current/receipt.json"


def require_deployed_db(db_pointer,repo=REPO):
    """Never prune the DB until the production site's published version agrees."""
    site={"hub-google/FoodRadar":"FoodRadar","hub-google/Foodradar-TW":"FoodRadar-TW"}[repo]
    import time
    url=f"https://fafagoback.github.io/{site}/version.json?cleanup={time.time_ns()}"
    with urlopen(Request(url,headers={"Cache-Control":"no-cache"}),timeout=30) as response:
        version=json.load(response)
    if (version.get("batch")!=db_pointer["batch"] or version.get("db_sha256")!=db_pointer["sha256"]):
        raise RuntimeError("Pages deployment does not match current HF SQLite; retaining all files")
    return version


def selection(paths,db_pointer,state_pointer,source_run,now=None):
    if not db_pointer or not state_pointer:
        raise ValueError("No active SQLite and exact incremental state")
    if db_pointer.get("format") not in ("foodradar-relational-overlay-v9","foodradar-relational-overlay-v10"):
        raise ValueError("Cannot prune unrecognized SQLite data")
    if db_pointer.get("format")=="foodradar-relational-overlay-v10" and not REPO.lower().endswith("-tw"):
        raise ValueError("V10 retention is FRT-only")
    if state_pointer.get("retention_days",60)!=60:
        raise ValueError("Unexpected active State retention policy")
    if db_pointer.get("batch")!=state_pointer.get("batch_id") or (
            db_pointer.get("sha256")!=state_pointer.get("db",{}).get("sha256")):
        raise ValueError("DB/State pointer provenance mismatch")
    live=db_pointer["path"]
    if live not in paths:
        raise ValueError("HF live SQLite disappeared")
    all_dbs=sorted(p for p in paths if SQLITE.fullmatch(p))
    if not all_dbs:
        raise ValueError("No active SQLite")
    protected_state={row["path"] for row in state_pointer["state"].values()}
    if not protected_state.issubset(paths):
        raise ValueError("Active per-store state disappeared")
    cutoff=(now or datetime.now(TW)).astimezone(TW)-timedelta(days=60)
    targets=set(p for p in all_dbs if p!=live)
    run_prefix=f"Stage/db/{source_run}/"
    for path in paths:
        match=RAW_FILE.fullmatch(path)
        if match:
            captured=datetime.strptime(match.group(1),"%Y%m%d%H%M%S").replace(tzinfo=TW)
            if captured<cutoff and match.group(1)<=db_pointer["batch"]:
                targets.add(path)
        match=STATE_VERSION.fullmatch(path)
        if match and path not in protected_state:
            targets.add(path)
        if path.startswith("State/current/") and path != STATE_POINTER:
            targets.add(path)
        # Remove Stage for the published source, or for a batch already superseded by the live DB.
        stage=re.fullmatch(r"Stage/db/\d+/(\d{14})/.+",path)
        if path.startswith(run_prefix) or (stage and stage.group(1)<=db_pointer["batch"]):
            targets.add(path)
    if targets & ({live}|protected_state):
        raise ValueError("Cleanup would delete an active DB or state")
    return sorted(targets)


def cleanup(source_run=None,api=None,apply=False):
    if source_run is not None and not str(source_run).isdecimal():
        raise ValueError("Invalid DB source run")
    api=api or HfApi(token=os.environ["HF_TOKEN"])
    revision=api.repo_info(repo_id=REPO,repo_type="dataset",revision="main").sha
    paths=set(api.list_repo_files(REPO,repo_type="dataset",revision=revision))
    def read(name):
        if name not in paths:
            raise ValueError("Required live release pointer missing: "+name)
        file=hf_hub_download(REPO,name,repo_type="dataset",revision=revision,token=api.token)
        return json.loads(Path(file).read_text(encoding="utf-8"))
    db,state=read(POINTER),read(STATE_POINTER)
    source_run=source_run or state.get("source_run_id")
    if not isinstance(source_run,str) or not source_run.isdecimal():
        raise ValueError("Current active State does not declare its verified 01 source run")
    targets=selection(paths,db,state,source_run)
    if state.get("source_run_id")!=source_run:
        raise ValueError("Cleanup source run differs from currently deployed release")
    print("FRT_HF_POSTDEPLOY_CLEANUP="+json.dumps({
        "mode":"apply" if apply else "dry-run","obsolete_files":len(targets),
        "protected_sqlite":db["path"],"raw_retention_days":60},ensure_ascii=False),flush=True)
    if not apply:
        return targets
    require_deployed_db(db)
    if os.getenv("GITHUB_REPOSITORY"):
        import sys
        sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"scripts"))
        from cleanup_artifacts import active_crawl, active_deploy
        if active_crawl() or active_deploy():
            raise RuntimeError("Active 01/02; refusing HF cleanup")
    # Check lease and live pointer before every bounded delete batch.
    for offset in range(0,len(targets),100):
        revision=api.repo_info(repo_id=REPO,repo_type="dataset",revision="main").sha
        if read(POINTER)!=db or read(STATE_POINTER)!=state:
            raise RuntimeError("Production changed while cleaning old files")
        if os.getenv("GITHUB_REPOSITORY") and (active_crawl() or active_deploy()):
            raise RuntimeError("A new 01/02 started; retaining remaining files")
        require_deployed_db(db)
        portion=targets[offset:offset+100]
        api.create_commit(REPO,repo_type="dataset",revision="main",parent_commit=revision,
                          operations=[CommitOperationDelete(path_in_repo=path) for path in portion],
                          commit_message="FRT post-Pages verified obsolete DB/State/Raw cleanup")
    revision=api.repo_info(repo_id=REPO,repo_type="dataset",revision="main").sha
    remaining=api.list_repo_files(REPO,repo_type="dataset",revision=revision)
    if set(remaining)!=paths-set(targets) or read(POINTER)!=db or read(STATE_POINTER)!=state:
        raise RuntimeError("HF cleanup inventory or live pointer changed")
    # History rewriting is irreversible. Only reclaim after real deletion and
    # only when the current release, refs and concurrent jobs remain protected.
    if targets and os.getenv("GITHUB_REPOSITORY") and os.getenv("GH_TOKEN"):
        refs=api.list_repo_refs(REPO,repo_type="dataset",include_pull_requests=True)
        extra=[r.ref for r in refs.branches if r.name!="main"]+[r.ref for r in refs.tags]
        extra += [r.ref for r in (getattr(refs,"pull_requests",None) or [])]
        if extra or active_crawl() or active_deploy():
            print("HF_HISTORY_SQUASH_DEFERRED: other refs or active runs",flush=True)
        elif len(api.list_repo_commits(REPO,repo_type="dataset",revision="main"))>1:
            if api.repo_info(repo_id=REPO,repo_type="dataset",revision="main").sha!=revision:
                raise RuntimeError("HF main changed; refusing history rewrite")
            require_deployed_db(db)
            api.super_squash_history(REPO,branch="main",repo_type="dataset",
                                     commit_message="Reclaim expired FR/FRT Raw and replaced releases")
            revision=api.repo_info(repo_id=REPO,repo_type="dataset",revision="main").sha
            if (set(api.list_repo_files(REPO,repo_type="dataset",revision=revision))!=set(remaining)
                    or read(POINTER)!=db or read(STATE_POINTER)!=state
                    or len(api.list_repo_commits(REPO,repo_type="dataset",revision="main"))!=1):
                raise RuntimeError("HF history squash failed inventory or pointer verification")
    sqlites=[p for p in remaining if SQLITE.fullmatch(p)]
    if sqlites != [db["path"]]:
        raise RuntimeError("FRT retained multiple SQLite database files")
    print("FRT_HF_VERIFIED_ONE_LIVE_DB="+json.dumps({
        "database":sqlites[0],"removed_files":len(targets)}),flush=True)
    return targets


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--source-run")
    p.add_argument("--apply",action="store_true")
    a=p.parse_args()
    cleanup(a.source_run,apply=a.apply)
