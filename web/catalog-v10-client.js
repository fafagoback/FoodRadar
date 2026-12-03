/** FRT-only V9/V10 adapter. One SQLite Worker; one processing Worker for V10.
 * V9 remains the default until the verified serving pointer is switched.
 */
import {sqlite} from "./sqlite-storage.js";
let opening=null;
async function getClient(){
  if(!opening)opening=(async()=>{
    const db=await sqlite();
    if(db.meta.format==="foodradar-relational-overlay-v9")return import("./sqlite-catalog.js");
    if(db.meta.format!=="foodradar-relational-overlay-v10")throw Error("Unsupported serving database");
    const worker=new Worker(new URL("./catalog-v10-worker.js",import.meta.url),{type:"module"});
    let seq=0,closed=false;
    const pending=new Map();
    function fail(error){
      if(closed)return;
      closed=true;
      worker.terminate();
      for(const p of pending.values()){clearTimeout(p.timer);p.reject(error);}
      pending.clear();
      opening=null;
    }
    worker.onerror=e=>fail(Error(e.message||"Catalog Worker failed"));
    worker.onmessage=async event=>{
      if(closed)return;
      const m=event.data;
      if(m.type==="sql"){
        try{
          const rows=await db.query(m.sql);
          const transfer=new Set();
          for(const row of rows)for(const value of Object.values(row)){
            if(value instanceof ArrayBuffer)transfer.add(value);
            else if(ArrayBuffer.isView(value)&&value.buffer instanceof ArrayBuffer)transfer.add(value.buffer);
          }
          if(!closed)worker.postMessage({type:"sql-result",id:m.id,rows},[...transfer]);
        }catch(e){if(!closed)worker.postMessage({type:"sql-result",id:m.id,error:String(e?.message||e)});}
      }else if(m.type==="result"){
        const p=pending.get(m.id);if(!p)return;
        pending.delete(m.id);clearTimeout(p.timer);
        if(m.error)p.reject(Error(m.error));else p.resolve(m.value);
      }
    };
    const call=(method,...args)=>new Promise((resolve,reject)=>{
      if(closed){reject(Error("Catalog Worker closed"));return;}
      const id=++seq,timer=setTimeout(()=>fail(Error("Catalog query timed out; reload to retry")),90000);
      pending.set(id,{resolve,reject,timer});
      worker.postMessage({type:"call",id,method,args});
    });
    await call("init",db.meta);
    const methods=["metadata","fastSummary","searchProductsPage","searchStoresPage","discountCount","packedCurrentProduct","packedHistory","overview"];
    return Object.fromEntries(methods.map(name=>[name,(...args)=>call(name,...args)]));
  })().catch(e=>{opening=null;throw e;});
  return opening;
}
export async function metadata(loc){return (await getClient()).metadata(loc);}
export async function fastSummary(loc){return (await getClient()).fastSummary(loc);}
export async function searchProductsPage(opts={}){
  const client=await getClient();
  if(client.scopedOverview&&!client.overview)return client.searchProductsPage(opts);
  const {onCount,shouldCount,...safe}=opts;
  const result=await client.searchProductsPage(safe);
  if(typeof onCount==="function"&&(!shouldCount||shouldCount()))onCount(result.total);
  return result;
}
export async function searchStoresPage(opts={}){return (await getClient()).searchStoresPage(opts);}
export async function discountCount(opts={}){return (await getClient()).discountCount(opts);}
export async function packedCurrentProduct(a,b){return (await getClient()).packedCurrentProduct(a,b);}
export async function packedHistory(a,b){return (await getClient()).packedHistory(a,b);}
export async function frScopedOverview(loc){
  const client=await getClient();
  return client.overview?client.overview(loc):client.frScopedOverview(loc);
}

export async function scopedOverview(loc){
  const client=await getClient();
  return client.overview?client.overview(loc):client.scopedOverview(loc);
}
