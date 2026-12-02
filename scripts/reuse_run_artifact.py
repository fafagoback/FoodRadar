"""Resume the same immutable GitHub producer, including an explicitly selected stopped run."""
import json,os,subprocess,sys,re,hashlib
from pathlib import Path
def outputs(**values):
    with open(os.environ["GITHUB_OUTPUT"],"a") as out:
        for k,v in values.items():out.write(k+"="+str(v)+"\n")
def api(path,*args):
    return subprocess.check_output(["gh","api",path,*args],text=True)
def current():return os.environ["GITHUB_RUN_ID"]
def resume_source():
    source=os.environ.get("FR_POOL_RESUME_RUN","")
    if not source:return None
    if not source.isdecimal() or int(source)>=int(current()):raise ValueError("Invalid older resume source")
    info=json.loads(api(f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{source}"))
    if str(info["id"])!=source or info.get("head_branch")!="main" or info.get("path")!=".github/workflows/crawl.yml" or info.get("status")!="completed" or info.get("conclusion") not in ("failure","cancelled","timed_out"):
        raise ValueError("Resume requires the original stopped failed MAIN 01 run")
    return source
def inventory(run=None):
    run=run or current()
    return set(api(f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{run}/artifacts?per_page=100","--paginate","--jq",".artifacts[] | select(.expired == false) | .name").splitlines())
def download(name,path,run=None):
    subprocess.run(["gh","run","download",run or current(),"--repo",os.environ["GITHUB_REPOSITORY"],"-n",name,"-D",path],check=True)
def main():
    mode=sys.argv[1]
    if mode=="plan-outputs":
        p=json.loads(Path("data/frt-db-plan.json").read_text())
        if p["source_run_id"]!=(resume_source() or current()):raise ValueError("Wrong immutable plan")
        batches=p["legacy_batches"]
        outputs(active=str(bool(p.get("weights"))).lower(),needs_raw_index=str(bool(batches)).lower(),matrix=json.dumps({"include":[{"batch":b} for b in batches or ["prior"]]}),batch_id=p["batch_id"])
        return
    if mode=="resume-raw":
        original=resume_source() or current()
        candidates=[current()] if os.environ.get("GITHUB_RUN_ATTEMPT","1")!="1" else []
        if original!=current():candidates.append(original)
        names={"fr-db-source","fr-current-raw","fr-current-raw-metadata"}
        source=next((run for run in dict.fromkeys(candidates) if names.issubset(inventory(run))),None)
        if not source:
            outputs(found="false",raw_run_id=current());return
        # No copying the large Raw; workers download that original producer's Artifact.
        download("fr-db-source","data",source)
        download("fr-current-raw-metadata","data/raw-stage",source)
        receipt=json.loads(Path("data/fr-db-source.json").read_text())
        raw=json.loads(Path("data/raw-stage/raw-receipt.json").read_text())
        if str(receipt["source_run_id"])!=original or receipt["batch_id"]!=raw["batch_id"]:raise ValueError("Raw receipt provenance mismatch")
        for filename,key in (("manifest.json","manifest_sha256"),("capture.index.json.zst","index_sha256")):
            if hashlib.sha256((Path("data/raw-stage")/filename).read_bytes()).hexdigest()!=raw[key]:raise ValueError("Raw metadata checksum mismatch")
        outputs(found="true",raw_run_id=source)
        return
    if mode=="legacy":
        source=resume_source()
        batch=os.environ["BATCH"]
        name="frt-hf-index-"+batch
        # Existing receipt is reused if present; otherwise only genuinely historical Raw is read from HF.
        candidates=[current()] if os.environ.get("GITHUB_RUN_ATTEMPT","1")!="1" else []
        if source:candidates.append(source)
        producer=next((run for run in dict.fromkeys(candidates) if name in inventory(run)),None)
        if producer:
            download(name,"data/hf-stage/"+batch,producer);outputs(found="true")
        else:outputs(found="false")
        return
    if mode=="db-plan":
        source=resume_source()
        candidates=[current()] if os.environ.get("GITHUB_RUN_ATTEMPT","1")!="1" else []
        if source:candidates.append(source)
        for run in dict.fromkeys(candidates):
            items=inventory(run)
            if "frt-db-stage-plan" not in items:continue
            if "fr-db-historical-inputs" not in items:raise RuntimeError("Original DB inputs missing; refusing to change plan")
            download("frt-db-stage-plan","data",run)
            doc=json.loads(Path("data/frt-db-plan.json").read_text())
            if str(doc["source_run_id"])!=(source or current()) or str(doc.get("pool_run_id"))!=(source or current()):raise ValueError("DB plan belongs to another pool")
            outputs(found="true",history_run_id=run,plan_run_id=run);return
        outputs(found="false",history_run_id=current(),plan_run_id=current());return
    if os.environ.get("GITHUB_RUN_ATTEMPT","1")=="1":
        outputs(found="false");return
    items=inventory()
    if mode=="discovery":
        feeds=sorted(n for n in items if re.fullmatch(r"foodradar-shared-feed-[a-f0-9]{16}",n))
        if len(feeds)>1:raise RuntimeError("Ambiguous original discovery; refusing to reseed")
        if not feeds:outputs(found="false");return
        feed=feeds[0];epoch=feed.split("-")[-1]
        roster="fr-worker-roster-"+epoch
        if roster not in items:raise RuntimeError("Original roster missing; refusing to replace it")
        download(feed,"data/discovery")
        download(roster,"data/worker-roster")
        if hashlib.sha256(Path("data/discovery/discovery.json").read_bytes()).hexdigest()[:16]!=epoch:raise ValueError("Original discovery hash differs")
        outputs(found="true")
    else:raise ValueError("Unknown reuse mode")
if __name__=="__main__":main()
