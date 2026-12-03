"""Version the original homepage for a verified single-DB release; no cards on Pages."""
from __future__ import annotations
import argparse,hashlib,json,os,re
from pathlib import Path
from urllib.request import Request,urlopen
from urllib.error import HTTPError
ROOT=Path(__file__).resolve().parents[1]
def version_assets(web):
    """Fixed filenames; only internal resource URLs carry an automatic version."""
    sources=sorted(p for p in web.rglob("*") if p.is_file()
                   and "_assets" not in p.relative_to(web).parts
                   and p.suffix in {".js",".mjs",".css",".wasm"})
    digest=hashlib.sha256()
    for p in sources:
        digest.update(p.relative_to(web).as_posix().encode()+b"\0")
        digest.update(hashlib.sha256(p.read_bytes()).digest())
    tag=digest.hexdigest()[:20]
    names={p.relative_to(web).as_posix() for p in sources}
    def rewrite(match):
        path=match.group(2)
        if path.removeprefix("./") not in names:return match.group(0)
        return match.group(1)+path+"?v="+tag+match.group(3)
    for html in (web/"index.html",web/"consumer-bridge.html"):
        if html.exists():
            content=html.read_text(encoding="utf-8")
            content=re.sub(r'(\b(?:src|href)=")([^"]+)(")',rewrite,content)
            html.write_text(content,encoding="utf-8")
    # Version the whole local module graph, including the SQLite worker and WASM.
    for p in sources:
        if p.suffix not in {".js",".mjs"} or "vendor" in p.relative_to(web).parts:
            continue
        def local_reference(match):
            path=match.group(2)
            target=(p.parent/path).resolve()
            if not target.is_relative_to(web.resolve()):return match.group(0)
            if target.relative_to(web.resolve()).as_posix() not in names:return match.group(0)
            return match.group(1)+path+"?v="+tag+match.group(1)
        content=p.read_text(encoding="utf-8")
        content=re.sub(r"""(['"])(\./[^'"\s?]+\.(?:js|mjs|css|wasm))\1""",local_reference,content)
        p.write_text(content,encoding="utf-8")
    build_fixed_entry(web)
    print("FR_ASSET_HASH="+tag)
    return tag

def build_fixed_entry(web):
    """Render the full homepage immediately; check for newer releases in the background."""
    index=web/"index.html"
    page=index.read_text(encoding="utf-8")
    pattern=r"(?ms)^\s*<script>\s*// Check exactly once on a new document.*?^\s*</script>"
    old=re.search(pattern,page)
    if old is None:raise ValueError("Missing version entry contract")
    version=re.search(r"window\.__APP_LOAD_TIME__\s*=\s*'([a-zA-Z0-9_-]+)'",old.group(0))
    if version is None:raise ValueError("Missing release version")
    marker='<script>window.__APP_LOAD_TIME__ = '+json.dumps(version.group(1))+'; window.__FR_ENTRY_READY__ = Promise.resolve(true);</script>'
    check="""<script>
(function(){
  const clean=new URL(location.href);
  if(clean.searchParams.has('_frv')||clean.searchParams.has('_frt')){
    clean.searchParams.delete('_frv');clean.searchParams.delete('_frt');
    history.replaceState(history.state,'',clean.href);
  }
  // Never block first paint or app bootstrap on the release endpoint.
  window.addEventListener('load',async function(){
    const controller=new AbortController();
    const timer=setTimeout(()=>controller.abort(),3000);
    try{
      const url=new URL('version.json',location.href);
      url.searchParams.set('_t',String(Date.now()));
      const response=await fetch(url,{cache:'no-store',signal:controller.signal});
      if(!response.ok)return;
      const latest=(await response.json()).version;
      if(typeof latest!=='string'||!/^[a-zA-Z0-9_-]{1,100}$/.test(latest))return;
      const key='foodradar:reload:'+location.pathname;
      const attempted=sessionStorage.getItem(key);
      if(latest===window.__APP_LOAD_TIME__){
        sessionStorage.removeItem(key);
        return;
      }
      // A CDN may briefly serve different releases. Reload at most once per
      // target in this tab; never change the URL or replace the document.
      if(attempted===latest)return;
      sessionStorage.setItem(key,latest);
      location.reload();
    }catch(_){
      // A failed check or unavailable session storage must not block the site.
    }finally{clearTimeout(timer);}
  },{once:true});
})();
</script>"""
    page=page[:old.start()]+"\n  "+marker+"\n  "+check+page[old.end():]
    index.write_text(page,encoding="utf-8")
    # Compatibility for previously cached loader-only index.html documents.
    # New documents never request site.html; it is only a legacy fallback.
    (web/"site.html").write_text(page,encoding="utf-8")
    # Cloudflare Pages can revalidate the entry; GitHub Pages ignores _headers.
    headers=web/"_headers"
    if not headers.exists():
        headers.write_text("/\n  Cache-Control: no-cache\n/index.html\n  Cache-Control: no-cache\n/version.json\n  Cache-Control: no-cache\n/site.html\n  Cache-Control: no-cache\n",encoding="utf-8")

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
