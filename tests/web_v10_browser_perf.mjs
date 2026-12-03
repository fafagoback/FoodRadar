/** Real SQLite HTTP Range/WASM browser benchmark, isolated from production.
 * Requires generated FRT web overlay, bundled vendor assets and Playwright.
 * Source files are immutable; only temporary copied assets use localhost.
 * Network is explicitly a simulated 20 Mbps / 100 ms RTT, not live HF.
 */
import assert from "node:assert/strict";
import {DatabaseSync} from "node:sqlite";
import {createServer} from "node:http";
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import {createHash} from "node:crypto";
import {chromium,webkit} from "playwright";
const [candidateDir,webDir,reportFile]=process.argv.slice(2);
if(!candidateDir||!webDir||!reportFile)throw Error("candidate dir, built web dir and report path required");
const basePath=path.resolve(candidateDir,"baseline.db"),newPath=path.resolve(candidateDir,"catalog.db");
const readMeta=file=>{
  const db=new DatabaseSync(file,{readOnly:true});
  try{
    const meta=Object.fromEntries(db.prepare("SELECT key,value FROM relational_meta").all().map(r=>[r.key,JSON.parse(r.value)]));
    const page_size=db.prepare("PRAGMA page_size").get().page_size;
    const sha256=createHash("sha256").update(fs.readFileSync(file)).digest("hex");
    return {format:meta.format,batch:meta.batch,counts:meta.counts,page_size,sha256,size:fs.statSync(file).size,
      path:"DB/previews/"+meta.batch+"/"+sha256.slice(0,16)+"/catalog.db"};
  }finally{db.close();}
};
const v9=readMeta(basePath),v10=readMeta(newPath);
assert.equal(v9.batch,v10.batch);
const root=await fsp.mkdtemp(path.join(os.tmpdir(),"frt-v10-browser-"));
await fsp.cp(webDir,root,{recursive:true});
const storageFile=path.join(root,"sqlite-storage.js");
const storage=await fsp.readFile(storageFile,"utf8");
if(!/const BASE="https:\/\/huggingface\.co\/datasets\/[^"]+";/.test(storage))throw Error("Unexpected storage source");
await fsp.writeFile(storageFile,storage.replace(/const BASE="https:\/\/huggingface\.co\/datasets\/[^"]+";/,'const BASE=new URL("./",import.meta.url).href;'));
const engineFile=path.join(root,"catalog-v10-engine.js"),engine=await fsp.readFile(engineFile,"utf8");
const marker="return resolveScope(geos,delivery.points,memberships,location);";
assert.equal(engine.split(marker).length,2);
let traces=[],mode="v9";
const mime={".js":"text/javascript",".mjs":"text/javascript",".wasm":"application/wasm",".html":"text/html",".json":"application/json"};
const server=createServer(async(req,res)=>{
  try{
    const pathname=new URL(req.url,"http://localhost").pathname;
    if(pathname==="/DB/current.json"){
      const meta=mode==="v9"?v9:v10;
      res.setHeader("Content-Type","application/json");
      res.setHeader("Cache-Control","no-store");
      res.end(JSON.stringify(meta));return;
    }
    if(pathname==="/"+v9.path||pathname==="/"+v10.path){
      const meta=pathname==="/"+v9.path?v9:v10,file=meta===v9?basePath:newPath;
      res.setHeader("Accept-Ranges","bytes");res.setHeader("Cache-Control","no-store");
      res.setHeader("Content-Type","application/octet-stream");
      const request=req.headers.range;
      if(req.method==="HEAD"){res.setHeader("Content-Length",meta.size);res.end();return;}
      const match=/^bytes=(\d+)-(\d*)$/.exec(request||"");
      if(!match)throw Error("Unexpected unbounded SQLite download");
      const a=Number(match[1]),b=match[2]?Math.min(Number(match[2]),meta.size-1):meta.size-1;
      if(a>b||a<0){res.writeHead(416,{"Content-Range":"bytes */"+meta.size});res.end();return;}
      const n=b-a+1,start=performance.now(),item={range:[a,b],bytes:n,ms:null};
      traces.push(item);
      // One serial connection budget approximates the specified link speed.
      await new Promise(r=>setTimeout(r,100+1000*n/2500000));
      res.writeHead(206,{"Content-Range":"bytes "+a+"-"+b+"/"+meta.size,"Content-Length":n});
      const stream=fs.createReadStream(file,{start:a,end:b});
      stream.pipe(res);res.on("finish",()=>item.ms=performance.now()-start);return;
    }
    if(pathname==="/benchmark.html"){
      res.setHeader("Content-Type","text/html");
      res.end("<!doctype html><meta charset=utf-8><script>window.UBER_RADAR_CONFIG={SINGLE_POINT:false,HF_SQLITE_POINTER:'DB/current.json'};window.__longTasks=[];try{new PerformanceObserver(l=>{for(const e of l.getEntries())window.__longTasks.push(e.duration)}).observe({entryTypes:['longtask']})}catch(e){}</script>");return;
    }
    const file=path.resolve(root,"."+pathname);
    if(!file.startsWith(root+path.sep)||!fs.existsSync(file)||!fs.statSync(file).isFile()){res.writeHead(404);res.end();return;}
    res.setHeader("Content-Type",mime[path.extname(file)]||"application/octet-stream");
    res.setHeader("Cache-Control","no-store");fs.createReadStream(file).pipe(res);
  }catch(e){res.writeHead(500);res.end(String(e));}
});
await new Promise(r=>server.listen(0,"127.0.0.1",r));
const url="http://127.0.0.1:"+server.address().port;
const places=[["台北",25.033,121.5654],["高雄",22.6273,120.3014],["花蓮",23.9911,121.6112],["澎湖",23.5654,119.5863]];
const results=[];
try{
  for(const [browserName,launcher] of [["chromium",chromium],["webkit",webkit]]){
    const browser=await launcher.launch({headless:true});
    try{
      for(const m of ["v9","v10-radius","v10-union"]){
        mode=m;
        await fsp.writeFile(engineFile,m==="v10-radius"?engine.replace("const wanted=new Set(initial.wanted.map(p=>p[0]));","return initial;\n      const wanted=new Set(initial.wanted.map(p=>p[0]));"):engine);
        for(const [place,lat,lon] of places){
          for(let repeat=0;repeat<5;repeat++){
            traces=[];
            const context=await browser.newContext(browserName==="webkit"?{viewport:{width:390,height:844},isMobile:true,deviceScaleFactor:3}:{viewport:{width:1440,height:900}});
            const page=await context.newPage();
            const result={browser:browserName,mode,place,repeat};
            try{
              await page.goto(url+"/benchmark.html",{waitUntil:"domcontentloaded",timeout:30000});
              let timer;
              const value=await Promise.race([page.evaluate(async({lat,lon})=>{
                const start=performance.now(),client=await import("./catalog-v10-client.js");
                const loc={enabled:true,latitude:lat,longitude:lon,radiusKm:5};
                const overview=await client.scopedOverview(loc),statMs=performance.now()-start;
                const found=await client.searchProductsPage({kind:"discounts",location:loc,minDiscount:30,minSavings:0,sort:"discount_desc",page:1,pageSize:50});
                return {statMs,firstPageMs:performance.now()-start,storeCount:overview.meta.source_counts.stores,products:overview.meta.active_products,
                  total:found.total,rows:found.rows.map(x=>[x.store_uuid,x.product_uuid,x.original_price,x.current_price,x.discount_pct,x.savings_amount,x.discount_started_at??null]),
                  maxLongTaskMs:Math.max(0,...window.__longTasks),heapBytes:performance.memory?.usedJSHeapSize??null};
              },{lat,lon}),new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error("Benchmark timeout")),180000);})]).finally(()=>clearTimeout(timer));
              Object.assign(result,value);
            }catch(e){result.error=String(e.message||e);}
            finally{
              result.rangeRequests=traces.length;
              result.rangeBytes=traces.reduce((n,x)=>n+x.bytes,0);
              result.rangeTrace=traces;
              await context.close();
              results.push(result);
              console.log("FRT_BROWSER_SAMPLE="+JSON.stringify({...result,rangeTrace:undefined,rows:undefined}));
              await fsp.writeFile(reportFile,JSON.stringify({batch:v10.batch,network:"simulated 20 Mbps, 100 ms per Range",results},null,2));
            }
          }
        }
      }
    }finally{await browser.close();}
  }
  const summaries=[];
  for(const browser of ["chromium","webkit"])for(const mode of ["v9","v10-radius","v10-union"])for(const [place] of places){
    const samples=results.filter(x=>x.browser===browser&&x.mode===mode&&x.place===place);
    const ok=samples.filter(x=>!x.error);
    const stat=k=>{const a=ok.map(x=>x[k]).sort((a,b)=>a-b);return a.length?{median:a[Math.floor(a.length/2)],p95:a[Math.ceil(a.length*.95)-1]}:null;};
    summaries.push({browser,mode,place,failures:samples.length-ok.length,firstPageMs:stat("firstPageMs"),rangeBytes:stat("rangeBytes"),rangeRequests:stat("rangeRequests"),maxLongTaskMs:stat("maxLongTaskMs")});
  }
  const parity=[];
  for(const browser of ["chromium","webkit"])for(const [place] of places){
    const a=results.find(x=>x.browser===browser&&x.mode==="v9"&&x.place===place&&!x.error);
    const b=results.find(x=>x.browser===browser&&x.mode==="v10-radius"&&x.place===place&&!x.error);
    parity.push({browser,place,equal:Boolean(a&&b&&a.storeCount===b.storeCount&&a.products===b.products&&a.total===b.total&&JSON.stringify(a.rows)===JSON.stringify(b.rows))});
  }
  await fsp.writeFile(reportFile,JSON.stringify({batch:v10.batch,network:"simulated 20 Mbps, 100 ms per Range",results,summaries,parity},null,2));
  if(parity.some(x=>!x.equal)||results.some(x=>x.error))throw Error("Browser correctness or reliability gate failed");
}finally{
  server.close();
  await fsp.rm(root,{recursive:true,force:true});
}
