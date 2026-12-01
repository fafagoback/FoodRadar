"""Version the original homepage for a verified single-DB release; no cards on Pages."""
from __future__ import annotations
import argparse,hashlib,json,os,re,shutil
from pathlib import Path
from urllib.request import Request,urlopen
from urllib.error import HTTPError
ROOT=Path(__file__).resolve().parents[1]
def version_assets(web):
    """Immutable asset URLs; data pointers and browser storage are untouched."""
    sources=sorted(p for p in web.rglob("*") if p.is_file()
                   and "_assets" not in p.relative_to(web).parts
                   and p.suffix in {".js",".mjs",".css",".wasm"})
    digest=hashlib.sha256()
    for p in sources:
        digest.update(p.relative_to(web).as_posix().encode()+b"\0")
        digest.update(hashlib.sha256(p.read_bytes()).digest())
    tag=digest.hexdigest()[:20]
    dest=web/"_assets"/tag
    for p in sources:
        target=dest/p.relative_to(web)
        target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(p,target)
    names={p.relative_to(web).as_posix() for p in sources}
    def rewrite(match):
        path=match.group(2)
        normalized=path.removeprefix("./")
        if normalized not in names:return match.group(0)
        return match.group(1)+"_assets/"+tag+"/"+normalized+match.group(3)
    for html in (web/"index.html",web/"consumer-bridge.html"):
        if html.exists():
            content=html.read_text(encoding="utf-8")
            content=re.sub(r'(\b(?:src|href)=")([^"]+)(")',rewrite,content)
            html.write_text(content,encoding="utf-8")
    print("FR_ASSET_HASH="+tag)
    return tag

def prepare(db_batch,web):
    if len(db_batch)!=14 or not db_batch.isdecimal():raise ValueError("Invalid immutable crawl batch")
    try:
        old=json.load(urlopen(Request("https://fafagoback.github.io/FoodRadar/version.json",
            headers={"Cache-Control":"no-cache"}),timeout=25))
    except HTTPError as e:
        if e.code!=404:raise
        old={}
    if str(old.get("batch",""))>db_batch:raise ValueError("Refuse to publish older DB batch")
    sha=os.environ.get("GITHUB_SHA","")
    if len(sha)!=40:raise ValueError("Release requires exact Git SHA")
    version=db_batch+"-sql-"+sha[:12]
    html=(web/"index.html").read_text(encoding="utf-8")
    if html.count("__FOODRADAR_RELEASE__")!=1:raise ValueError("Unexpected site version placeholder")
    (web/"index.html").write_text(html.replace("__FOODRADAR_RELEASE__",version),encoding="utf-8")
    asset_hash=version_assets(web)
    (web/"version.json").write_text(json.dumps({
        "asset_hash":asset_hash,
        "version":version,"batch":db_batch,"commit":sha,"data_revision":"sqlite-v9",
        "storage":"huggingface-single-sqlite"},ensure_ascii=False,indent=2),encoding="utf-8")
    print("FR_SQLITE_VERSION="+version)

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--batch")
    p.add_argument("--assets-only",action="store_true")
    p.add_argument("--web-dir",default=str(ROOT/"web"))
    x=p.parse_args()
    if x.assets_only:
        web=Path(x.web_dir)
        tag=version_assets(web)
        path=web/"version.json"
        meta=json.loads(path.read_text(encoding="utf-8"))
        meta["asset_hash"]=tag
        path.write_text(json.dumps(meta,ensure_ascii=False),encoding="utf-8")
    else:
        if not x.batch:p.error("--batch is required unless --assets-only")
        prepare(x.batch,Path(x.web_dir))
