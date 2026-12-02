"""Reuse original immutable same-run plans rather than producing a different roster."""
import json,os,subprocess,sys,re
from pathlib import Path
def outputs(**values):
    with open(os.environ["GITHUB_OUTPUT"],"a") as out:
        for k,v in values.items():out.write(k+"="+str(v)+"\n")
def inventory():
    cmd=["gh","api","--paginate",f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{os.environ['GITHUB_RUN_ID']}/artifacts?per_page=100","--jq",".artifacts[] | select(.expired == false) | .name"]
    return set(subprocess.check_output(cmd,text=True).splitlines())
def download(name,path):
    subprocess.run(["gh","run","download",os.environ["GITHUB_RUN_ID"],"--repo",os.environ["GITHUB_REPOSITORY"],"-n",name,"-D",path],check=True)
def main():
    mode=sys.argv[1]
    if mode=="plan-outputs":
        p=json.loads(Path("data/frt-db-plan.json").read_text())
        if p["source_run_id"]!=os.environ["GITHUB_RUN_ID"]:raise ValueError("Wrong immutable plan")
        batches=p["legacy_batches"]
        outputs(active=str(bool(p.get("weights"))).lower(),needs_raw_index=str(bool(batches)).lower(),matrix=json.dumps({"include":[{"batch":b} for b in batches or ["prior"]]}),batch_id=p["batch_id"])
        return
    if os.environ.get("GITHUB_RUN_ATTEMPT","1")=="1":
        outputs(found="false");return
    items=inventory()
    if mode=="discovery":
        feeds=sorted(n for n in items if re.fullmatch(r"foodradar-shared-feed-[a-f0-9]{16}",n))
        if len(feeds)>1:raise RuntimeError("Ambiguous original discovery; refusing to reseed")
        if not feeds:
            # An interrupted initial discovery may be rerun, but any seeded pool is checked by init.
            outputs(found="false");return
        feed=feeds[0];epoch=feed.split("-")[-1]
        roster="fr-worker-roster-"+epoch
        if roster not in items:raise RuntimeError("Original roster missing; refusing to replace it")
        download(feed,"data/discovery")
        download(roster,"data/worker-roster")
        p=Path("data/discovery/discovery.json")
        import hashlib
        if hashlib.sha256(p.read_bytes()).hexdigest()[:16]!=epoch:raise ValueError("Original discovery hash differs")
        outputs(found="true")
    elif mode=="db-plan":
        if "frt-db-stage-plan" not in items:
            outputs(found="false");return
        if "fr-db-historical-inputs" not in items:raise RuntimeError("Original DB inputs missing; refusing to change plan")
        download("frt-db-stage-plan","data")
        outputs(found="true")
    else:raise ValueError("Unknown reuse mode")
if __name__=="__main__":main()
