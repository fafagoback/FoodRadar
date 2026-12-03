/** Verified read-only HF SQLite Range/CORS client; no client secrets or UE API. */
const BASE="https://huggingface.co/datasets/hub-google/FoodRadar/resolve/main/";
const FORMAT="foodradar-relational-overlay-v9";
const V10="foodradar-relational-overlay-v10";
async function fetchTimed(url,opts,ms=20000){
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),ms);
  try{return await fetch(url,{...opts,signal:controller.signal});}
  finally{clearTimeout(timer);}
}
let opening=null;
export async function sqlite(){
  if(opening)return opening;
  opening=(async()=>{
    const pointer=window.UBER_RADAR_CONFIG?.HF_SQLITE_POINTER||"DB/current.json";
    const candidate=window.UBER_RADAR_CONFIG?.V10_CANDIDATE===true;
    if(!["DB/current.json","DB/preview.json"].includes(pointer)&&!(candidate&&pointer==="DB/v10-candidate.json"))
      throw Error("Unexpected database pointer");
    const moduleReady=import("./vendor/relational-vfs.mjs");
    // Start WASM wrapper loading while resolving the immutable database pointer.
    moduleReady.catch(()=>{});
    // After Chrome discards a tab, a cached view may still refer to an older
    // immutable release. Keep its query source until the user clicks refresh.
    const restored=window.__FR_RESTORE_SQLITE_META__;
    let meta;
    if(restored) {
      meta={...restored};
    } else {
      const res=await fetchTimed(BASE+pointer,{cache:"no-store",mode:"cors"});
      if(!res.ok)throw Error("HF database metadata HTTP "+res.status);
      meta=await res.json();
    }
    if((meta.format!==FORMAT&&!(meta.format===V10&&window.UBER_RADAR_CONFIG?.SINGLE_POINT===false))||
       (candidate&&pointer==="DB/v10-candidate.json"&&meta.format!==V10)||
       !/^DB\/previews\/\d{14}\/[a-f0-9]{16}\/catalog\.db$/.test(meta.path)||
       !Number.isSafeInteger(meta.size)||meta.size<=0||
       ![1024,2048,4096,8192].includes(meta.page_size))
      throw Error("Invalid relational SQLite release");
    const url=BASE+meta.path;
    const response=await fetchTimed(url,{headers:{Range:"bytes=0-1023"},mode:"cors"});
    if(response.status!==206||
       response.headers.get("Content-Range")!=="bytes 0-1023/"+meta.size)
      throw Error("HF byte-range read/CORS unavailable");
    const {createDbWorker}=await moduleReady;
    const worker=await createDbWorker([{from:"inline",config:{
      // Amortise Hugging Face round-trip latency across 16 SQLite pages.
      // Database remains the single canonical HF SQLite, not a Pages copy.
      serverMode:"full",url,requestChunkSize:Math.max(32768,meta.page_size*16)
    }}],new URL("./vendor/sqlite.worker.js",import.meta.url).href,
       new URL("./vendor/sql-wasm.wasm",import.meta.url).href);
    const [batch,counts]=await Promise.all([
      worker.db.query("SELECT value FROM relational_meta WHERE key='batch'"),
      worker.db.query("SELECT value FROM relational_meta WHERE key='counts'")
    ]);
    if(JSON.parse(batch[0]?.value||"null")!==meta.batch)
      throw Error("SQLite source batch and pointer mismatch");
    if(meta.format===V10){
      const rows=await worker.db.query("SELECT value FROM relational_meta WHERE key='format'");
      if(JSON.parse(rows[0]?.value||"null")!==V10)throw Error("SQLite format mismatch");
    }
    meta.counts=JSON.parse(counts[0]?.value||"null");
    if(!meta.counts?.links||!meta.counts?.stores)
      throw Error("Empty relational source");
    let tail=Promise.resolve();
    const query=sql=>{
      const pending=tail.then(()=>worker.db.query(sql));
      tail=pending.catch(()=>{});
      return pending;
    };
    window.__FR_SQLITE_POINTER_META__={format:meta.format,path:meta.path,size:meta.size,page_size:meta.page_size,batch:meta.batch};
    window.__FR_SQLITE_RELEASE__={batch:meta.batch,bytes:meta.size,
      products:meta.counts.links,stores:meta.counts.stores};
    return {query,meta};
  })().catch(err=>{opening=null;throw err;});
  return opening;
}
