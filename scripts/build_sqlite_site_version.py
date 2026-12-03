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
    """Publish one fixed entry and one fixed page; never redirect the address bar."""
    index=web/"index.html"
    page=index.read_text(encoding="utf-8")
    # Both the current FR and the pinned FRT layout have this entry contract.
    pattern=r"(?ms)^\s*<script>\s*// Check exactly once on a new document.*?^\s*</script>"
    old=re.search(pattern,page)
    if old is None:raise ValueError("Missing version entry contract")
    version=re.search(r"window\.__APP_LOAD_TIME__\s*=\s*'([a-zA-Z0-9_-]+)'",old.group(0))
    if version is None:raise ValueError("Missing release version")
    marker='<script>window.__APP_LOAD_TIME__ = '+json.dumps(version.group(1))+'; window.__FR_ENTRY_READY__ = Promise.resolve(true);</script>'
    page=page[:old.start()]+"\n  "+marker+page[old.end():]
    # The actual site keeps its HTML, layout, scripts and SEO unchanged.
    (web/"site.html").write_text(page,encoding="utf-8")
    head=page.split("</head>",1)[0]
    metadata="\n".join(re.findall(r'(?is)<title>.*?</title>|<meta\b[^>]*>|<link\b[^>]*rel="canonical"[^>]*>|<script type="application/ld\+json">.*?</script>',head))
    seo=re.search(r"(?s)<!-- FOODRADAR SEO INFO START -->.*?<!-- FOODRADAR SEO INFO END -->",page)
    loader="""<script>
(async function(){
  // Remove legacy cache-busting parameters only; normal visits never change URL.
  const clean=new URL(location.href);
  if(clean.searchParams.has('_frv')||clean.searchParams.has('_frt')){
    clean.searchParams.delete('_frv');clean.searchParams.delete('_frt');
    history.replaceState(history.state,'',clean.href);
  }
  const request=async (url,cache)=>{
    const controller=new AbortController();
    const timer=setTimeout(()=>controller.abort(),15000);
    try{
      const response=await fetch(url,{cache,signal:controller.signal});
      if(!response.ok)throw Error('HTTP '+response.status);
      return await response.text();
    }finally{clearTimeout(timer);}
  };
  const versionURL=new URL('version.json',location.href);
  versionURL.searchParams.set('_t',String(Date.now()));
  let version=null;
  try{
    const info=JSON.parse(await request(versionURL,'no-store'));
    if(typeof info.version==='string'&&/^[a-zA-Z0-9_-]{1,100}$/.test(info.version))version=info.version;
  }catch(_){}
  const pageURL=new URL('site.html',location.href);
  if(version)pageURL.searchParams.set('v',version);
  else pageURL.searchParams.set('_t',String(Date.now()));
  const matches=text=>{
    const match=text.match(/window\\.__APP_LOAD_TIME__\\s*=\\s*"([a-zA-Z0-9_-]+)"/);
    return !!match&&(!version||match[1]===version);
  };
  try{
    let html=await request(pageURL,version?'default':'no-store');
    if(!matches(html)){
      pageURL.searchParams.set('_t',String(Date.now()));
      html=await request(pageURL,'no-store');
    }
    if(!matches(html))throw Error('Release not yet available');
    // The entry has no application scripts, so the new document runs them once.
    // Explicit open/write/close preserves the top-level URL and HTML script order.
    document.open();document.write(html);document.close();
  }catch(error){
    const status=document.getElementById('fr-entry-status');
    status.textContent='網站暫時無法載入，請按重新整理。';
    console.error('FoodRadar entry:',error);
  }
})();
</script>"""
    shell=('<!DOCTYPE html>\n<html lang="zh-TW"><head>\n'+metadata+
           '\n</head><body><main><p id="fr-entry-status" role="status">網站載入中…</p>'+
           (seo.group(0) if seo else '')+'</main><noscript>請啟用 JavaScript。</noscript>'+
           loader+'</body></html>\n')
    index.write_text(shell,encoding="utf-8")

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
