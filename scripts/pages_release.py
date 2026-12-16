"""Use producer publication receipt; HF pointer only for standalone deploy."""
import argparse,json,os,re,subprocess,sys
from pathlib import Path
from urllib.request import Request,urlopen
from urllib.error import HTTPError
ROOT=Path(__file__).resolve().parents[1]
def main():
    p=argparse.ArgumentParser();p.add_argument("--source-report",type=Path,required=True);a=p.parse_args()
    if a.source_report.is_file():
        meta=json.loads(a.source_report.read_text())["db"]
    else:
        if os.environ.get("FR_PUBLICATION_SOURCE"):
            raise FileNotFoundError("Requested producer publication receipt is missing")
        repo=json.loads((ROOT/"config.json").read_text())["hf_repo_id"]
        try:
            with urlopen(Request("https://huggingface.co/datasets/"+repo+"/resolve/main/DB/current.json",headers={"Cache-Control":"no-cache"}),timeout=30) as response:
                meta=json.load(response)
        except HTTPError as exc:
            if exc.code!=404 or not repo.lower().endswith("-tw"):raise
            # Preserve FRT's existing first-deployment shell without pretending a DB exists.
            web=ROOT/"web";sha=os.environ["GITHUB_SHA"];version="pending-"+sha[:12]
            html=web/"index.html";html.write_text(html.read_text().replace("__FOODRADAR_RELEASE__",version))
            with (web/"config.js").open("a") as stream:stream.write("\nwindow.FRT_DATA_PENDING = true;\n")
            (web/"version.json").write_text(json.dumps({"version":version,"batch":"","commit":sha,"data_revision":"pending"}))
            subprocess.run([sys.executable,"scripts/build_sqlite_site_version.py","--assets-only"],check=True)
            return
    cfg=json.loads((ROOT/"config.json").read_text())
    formats=["foodradar-relational-overlay-v9"]
    if cfg["hf_repo_id"].lower().endswith("-tw") and cfg.get("v10_reader") is True:
        formats.append("foodradar-relational-overlay-v10")
    if meta.get("format") not in formats or not re.fullmatch(r"\d{14}",meta.get("batch","")) or not re.fullmatch(r"[a-f0-9]{64}",meta.get("sha256","")) or not meta.get("path"):
        raise ValueError("Invalid published release")
    subprocess.run([sys.executable,"scripts/configure_sqlite_site.py","--pointer","DB/current.json"],check=True)
    subprocess.run([sys.executable,"scripts/build_sqlite_site_version.py","--batch",meta["batch"]],check=True)
    file=ROOT/"web/version.json";version=json.loads(file.read_text())
    version.update(db_sha256=meta["sha256"],db_path=meta["path"],
                   data_revision="sqlite-v10" if meta["format"].endswith("-v10") else "sqlite-v9",
                   reader_formats=formats)
    file.write_text(json.dumps(version,ensure_ascii=False))
if __name__=="__main__":main()
