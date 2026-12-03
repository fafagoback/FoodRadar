/** Original FoodRadar website API, served directly from the ONE normalized
 *  and compact 60-day HF SQLite. No Pages products, no HF tokens, no HTTP to UE.
 *  Supports legacy overlay-v9, compact-web-v2 (v2), and compact-web-v2 (v3).
 */
import {sqlite} from "./sqlite-storage.js";
import {decompress,decode} from "./vendor/catalog-codecs.mjs";
let loading=null, state=null;
const URL_PREFIX="https://www.ubereats.com/tw/store/";
const UUID_CHUNK_SIZE=2048;
const DETAIL_COLS=[
  "desc","price","qty","ptype","eff_p","order_url",
  "first","last","listed","mstreak","rprices",
  "bflags","ev_status","ref_p","d_amt","d_pct",
  "pdir","pchg_amt","pchg_pct",
  "sd_ref","sd_pct","sd_amt",
  "ar_ref","ar_pct","ar_amt","ar_cnt",
  "mq_p","mq_eff","mq_ptype","mq_qty","vd_pct",
  "cw_disp","cw_npromo","cw_avail","cw_clabel",
  "cw_puuid","cw_cuuid","cw_secs","cw_subsecs","cw_extra"
];
const utf8Decoder=new TextDecoder("utf-8");
const norm=x=>String(x??"").normalize("NFKC").toLocaleLowerCase().replace(/\s+/g,"");
const money=x=>Number(x)||0;
const unpack=x=>decode(decompress(new Uint8Array(x)));
function uuid(x){
  if(typeof x==="string")return x;
  const h=Array.from(x||[],b=>b.toString(16).padStart(2,"0")).join("");
  return h.length===32?[h.slice(0,8),h.slice(8,12),h.slice(12,16),h.slice(16,20),h.slice(20)].join("-"):h;
}
function uuidBase64Url(x){
  const b=new Uint8Array(x);
  let bin="";
  for(let i=0;i<b.length;i++)bin+=String.fromCharCode(b[i]);
  return btoa(bin).replace(/\+/g,"-").replace(/\//g,"_").replace(/=+$/,"");
}
function numDec(v){
  return v===null||v===undefined?null:Array.isArray(v)?Number(v[0]):Number(v)/100;
}
function decompactFloat(v){
  return v===null||v===undefined?null:Array.isArray(v)?Number(v[0]):v>=0?Number(v):-Number(v)/100;
}
function decompactCents(v){
  return v===null||v===undefined?null:Array.isArray(v)?Math.round(Number(v[0])*100):v>=0?Number(v)*100:-Number(v);
}
function shortUrlDec(v){
  return v===null||v===undefined?null:v===""?"":v.startsWith("!")?v.slice(1):URL_PREFIX+v;
}
function leb128Decode(bytes,count){
  const out=new Array(count);
  let i=0;
  for(let k=0;k<count;k++){
    let v=0,shift=0;
    for(;;){
      const b=bytes[i++];
      v|=(b&0x7f)<<shift;
      if(!(b&0x80))break;
      shift+=7;
    }
    out[k]=v;
  }
  return out;
}
function zigzagLeb128Decode(bytes,count){
  const out=new Array(count);
  let i=0;
  for(let k=0;k<count;k++){
    let z=0,shift=0;
    for(;;){
      const b=bytes[i++];
      z|=(b&0x7f)<<shift;
      if(!(b&0x80))break;
      shift+=7;
    }
    out[k]=(z>>>1)^-(z&1);
  }
  return out;
}
function colDecode(col,count){
  const [kind,payload]=col;
  if(kind===0)return payload;
  if(kind===1){const a=new Array(count);a.fill(payload);return a;}
  if(kind===2){const out=new Array(count);let acc=0;for(let i=0;i<count;i++){acc+=payload[i];out[i]=acc;}return out;}
  if(kind===3){const raw=new Uint8Array(payload),out=new Array(count);for(let i=0;i<count;i++)out[i]=(raw[i>>3]>>(i&7))&1;return out;}
  if(kind===4){const [def,ex]=payload,out=new Array(count);out.fill(def);for(const [idx,val] of ex)out[idx]=val;return out;}
  if(kind===5){const raw=new Uint8Array(payload),out=new Array(count);for(let i=0;i<count;i++)out[i]=raw[i];return out;}
  if(kind===6){
    const [def,exIdxBytes,exVal]=payload,out=new Array(count);
    out.fill(def);
    const deltas=leb128Decode(new Uint8Array(exIdxBytes),exVal.length);
    let idx=0;
    for(let i=0;i<exVal.length;i++){idx+=deltas[i];out[idx]=exVal[i];}
    return out;
  }
  throw Error("Unknown compact column encoding "+kind);
}
function frontDecodeUtf8(encoded){
  const prefixes=new Uint8Array(encoded[0]),big=encoded[1],suffix=new Uint8Array(encoded[3]);
  const count=prefixes.length,lengths=colDecode(encoded[2],count),out=new Array(count);
  let prev=new Uint8Array(0),bigIdx=0,offset=0;
  for(let i=0;i<count;i++){
    let p=prefixes[i];if(p===255)p=big[bigIdx++];
    const slen=lengths[i],cur=new Uint8Array(p+slen);
    if(p>0)cur.set(prev.subarray(0,p),0);
    if(slen>0)cur.set(suffix.subarray(offset,offset+slen),p);
    offset+=slen;out[i]=utf8Decoder.decode(cur);prev=cur;
  }
  return out;
}
function frontDecodeBytes(encoded){
  const prefixes=new Uint8Array(encoded[0]),big=encoded[1],suffix=new Uint8Array(encoded[3]);
  const count=prefixes.length,lengths=leb128Decode(new Uint8Array(encoded[2]),count),out=new Array(count);
  let prev=new Uint8Array(0),bigIdx=0,offset=0;
  for(let i=0;i<count;i++){
    let p=prefixes[i];if(p===255)p=big[bigIdx++];
    const slen=lengths[i],cur=new Uint8Array(p+slen);
    if(p>0)cur.set(prev.subarray(0,p),0);
    if(slen>0)cur.set(suffix.subarray(offset,offset+slen),p);
    offset+=slen;out[i]=cur;prev=cur;
  }
  return out;
}
function adaptiveCjkDecode(bytes,c1Chars,c2Chars){
  const pages=(c2Chars.length+255)>>8,c1Base=0x80+pages;
  let out="",i=0;
  while(i<bytes.length){
    const b=bytes[i];
    if(b<0x80){out+=String.fromCharCode(b);i++;}
    else if(b<c1Base){out+=c2Chars[((b-0x80)<<8)|bytes[i+1]];i+=2;}
    else if(b<0xfe){out+=c1Chars[b-c1Base];i++;}
    else if(b===0xfe){out+=String.fromCharCode((bytes[i+1]<<8)|bytes[i+2]);i+=3;}
    else{out+=String.fromCodePoint((bytes[i+1]<<16)|(bytes[i+2]<<8)|bytes[i+3]);i+=4;}
  }
  return out;
}
function unpackStringDict(rawObj,cjkPair){
  if(cjkPair)return frontDecodeBytes(rawObj).map(b=>adaptiveCjkDecode(b,cjkPair[0],cjkPair[1]));
  return Array.isArray(rawObj)&&rawObj.length===2&&rawObj[0]===1&&Array.isArray(rawObj[1])?frontDecodeUtf8(rawObj[1]):rawObj;
}
function unpackUuids122(pack){
  const [n,tagsRaw,pbitsRaw,ex]=pack;
  const tags=new Uint8Array(tagsRaw),pbits=new Uint8Array(pbitsRaw),out=new Array(n);
  let bitbuf=0n,bitlen=0,bi=0,exi=0;
  const M122=(1n<<122n)-1n,M62=(1n<<62n)-1n;
  for(let i=0;i<n;i++){
    const t=tags[i];
    if(t===2){out[i]=uuid(ex[exi++]);}
    else{
      while(bitlen<122){bitbuf=(bitbuf<<8n)|BigInt(pbits[bi++]);bitlen+=8;}
      const shift=BigInt(bitlen-122);
      const val122=(bitbuf>>shift)&M122;
      bitlen-=122;
      bitbuf&=(1n<<shift)-1n;
      const v128=((val122>>74n)<<80n)|(BigInt(4+t)<<76n)|(((val122>>62n)&0xFFFn)<<64n)|(2n<<62n)|(val122&M62);
      const h=v128.toString(16).padStart(32,"0");
      out[i]=`${h.slice(0,8)}-${h.slice(8,12)}-${h.slice(12,16)}-${h.slice(16,20)}-${h.slice(20)}`;
    }
  }
  return out;
}
function expandCompactIndex(raw){
  const {ts,ptype,shops:rawShops}=raw;
  const tok=(arr,idx)=>idx==null||idx<0?null:arr[idx];
  return rawShops.map(([h,pPack])=>{
    const n=Number(pPack[0])||0;
    const items=new Array(n);
    if(n>0){
      const names=colDecode(pPack[1],n),cats=colDecode(pPack[2],n),pids=colDecode(pPack[3],n),
        flags=colDecode(pPack[4],n),dpct=colDecode(pPack[5],n),dsav=colDecode(pPack[6],n),
        listed=colDecode(pPack[7],n),pt=colDecode(pPack[8],n),
        vprice=colDecode(pPack[9],n),vpct=colDecode(pPack[10],n);
      for(let i=0;i<n;i++){
        const f=flags[i],vp=numDec(vprice[i]);
        items[i]=[i,names[i],cats[i],pids[i],f&15,numDec(dpct[i])||0,numDec(dsav[i])||0,
          tok(ts,listed[i])||"",(f>>4)&1,(f>>5)&1,(f>>6)&1,tok(ptype,pt[i])||"",
          vp!==null&&vp>0?vp*100:null,numDec(vpct[i])||0];
      }
    }
    return [h[0],h[1],h[2],h[3],h[4],h[5],h[6],h[7],h[8],tok(ts,h[9]),tok(ts,h[10]),
      items,h[12],shortUrlDec(h[13]),h[11],h[14],h[15],h[16],h[17]];
  });
}
function sparseMapDecode(pair){
  const [idxBytes,vals]=pair,map=new Map();
  if(!vals.length)return map;
  const deltas=leb128Decode(new Uint8Array(idxBytes),vals.length);
  let acc=0;
  for(let i=0;i<vals.length;i++){acc+=deltas[i];map.set(acc,vals[i]);}
  return map;
}
function expandCompactIndexV3(raw,storeRowById,pricesMap){
  const {ts,heads,counts}=raw;
  const tok=(arr,idx)=>idx==null||idx<0?null:arr[idx];
  const nShops=counts.length;
  let total=0;for(let i=0;i<nShops;i++)total+=counts[i];
  const namesD=zigzagLeb128Decode(new Uint8Array(raw.names),total);
  const catsD=zigzagLeb128Decode(new Uint8Array(raw.cats),total);
  const pids=leb128Decode(new Uint8Array(raw.pids),total);
  const flags=new Uint8Array(raw.flags);
  const listed=colDecode(raw.listed,total);
  const dpctMap=sparseMapDecode(raw.dpct);
  const dsavMap=sparseMapDecode(raw.dsav);
  const vpctMap=sparseMapDecode(raw.vpct);
  const [hIds,hFirst,hLast,hTotalMenu,hAddr,hUrlRem,hScId,hScPos,hHcId,hHcPos]=heads;
  const out=new Array(nShops);
  let off=0;
  for(let sIdx=0;sIdx<nShops;sIdx++){
    const sid=Number(hIds[sIdx]),st=storeRowById.get(sid);
    const urlRem=hUrlRem[sIdx];
    const orderUrl=Array.isArray(urlRem)?shortUrlDec(urlRem[0]):
      URL_PREFIX+encodeURIComponent(urlRem===null?(st.name||""):urlRem)+"/"+uuidBase64Url(st.uuid);
    const n=counts[sIdx],items=new Array(n);
    let nm=0,ct=0;
    for(let j=0;j<n;j++){
      nm+=namesD[off];ct+=catsD[off];
      const pid=pids[off],f=flags[off],pr=pricesMap.get(pid);
      const dpRaw=dpctMap.get(off),dsRaw=dsavMap.get(off),vpRaw=vpctMap.get(off);
      const vprice=(f&128)&&pr&&pr.effective_cents>0?Number(pr.effective_cents):null;
      const vpct=vpRaw===undefined?0:(Array.isArray(vpRaw)?(numDec(vpRaw[0])||0):Number(vpRaw));
      items[j]=[j,nm,ct,pid,f&15,dpRaw===undefined?0:(numDec(dpRaw)||0),
        dsRaw===undefined?0:(numDec(dsRaw)||0),tok(ts,listed[off])||"",
        (f>>4)&1,(f>>5)&1,(f>>6)&1,pr?.promotion||"",vprice,vpct];
      off++;
    }
    out[sIdx]=[sid,st.name,st.city,st.locality,st.lat,st.lon,st.rating,st.review_count,
      Number(st.active),tok(ts,hFirst[sIdx]),tok(ts,hLast[sIdx]),items,
      hAddr[sIdx],orderUrl,hTotalMenu[sIdx],hScId[sIdx],hScPos[sIdx],hHcId[sIdx],hHcPos[sIdx]];
  }
  return out;
}
function distance(a,b,c,d){
  if(![a,b,c,d].every(Number.isFinite))return Infinity;
  const r=Math.PI/180,lat=(c-a)*r,lon=(d-b)*r;
  const h=Math.sin(lat/2)**2+Math.cos(a*r)*Math.cos(c*r)*Math.sin(lon/2)**2;
  return 12742*Math.asin(Math.min(1,Math.sqrt(h)));
}
function nearby(s,location){
  if(!location?.enabled)return true;
  return distance(Number(location.latitude),Number(location.longitude),Number(s[4]),Number(s[5]))
    <=Number(location.radiusKm);
}
function priceOf(d,p){return d.prices.get(Number(p[3]))||null;}
function originalPrice(d,p){const t=priceOf(d,p);return t?Number(t.effective_cents)/100:0;}
async function load(){
  if(state)return state;
  if(loading)return loading;
  loading=(async()=>{
    const db=await sqlite();
    const [index,dicts,priceRows,storeRows]=await Promise.all([
      db.query("SELECT payload FROM relational_frontend_index WHERE key='shops'"),
      db.query("SELECT key,payload FROM dictionary WHERE key IN ('__cjk','product_name','category','__crawl_batches','__batch_keys','__metadata')"),
      db.query("SELECT id,original_cents,effective_cents,quantity,promotion FROM relational_prices"),
      db.query("SELECT id,uuid,name,city,locality,lat,lon,rating,review_count,active FROM relational_stores")
    ]);
    if(index.length!==1||!dicts.length||!storeRows.length)throw Error("SQLite reference inventory is missing");
    const rawD={};
    for(const entry of dicts)rawD[entry.key]=unpack(entry.payload);
    const cjkPair=rawD.__cjk||null;
    const d={};
    for(const key of Object.keys(rawD)){
      if(key==="__cjk")continue;
      d[key]=(key==="product_name"||key==="category")?unpackStringDict(rawD[key],cjkPair):rawD[key];
    }
    const storeRowById=new Map(storeRows.map(x=>[Number(x.id),x]));
    const prices=new Map(priceRows.map(p=>[Number(p.id),p]));
    const rawIndex=unpack(index[0].payload);
    const isV3=Boolean(rawIndex&&!Array.isArray(rawIndex)&&rawIndex.v===3);
    const isCompactV2=Boolean(rawIndex&&!Array.isArray(rawIndex)&&(rawIndex.v===2||isV3));
    const shops=isV3?expandCompactIndexV3(rawIndex,storeRowById,prices):
      isCompactV2?expandCompactIndex(rawIndex):rawIndex;
    const compactMeta=isCompactV2?{ts:rawIndex.ts,ptype:rawIndex.ptype,ev:rawIndex.ev,
      pdir:rawIndex.pdir,avail:rawIndex.avail,npromo:rawIndex.npromo,
      clabel:rawIndex.clabel,rprices:rawIndex.rprices||[]}:null;
    const ids=new Map(storeRows.map(x=>[Number(x.id),uuid(x.uuid)]));
    const byId=new Map(shops.map(s=>[Number(s[0]),s]));
    const byUuid=new Map(shops.map(s=>[ids.get(Number(s[0])),s]));
    const batches=d.__crawl_batches||[];
    const times=batches.map(r=>String(r[1]||"")).filter(Boolean);
    if(!times.length)throw Error("No verified source batch times");
    const latest=times.reduce((x,y)=>x>y?x:y);
    const baseline=times.reduce((x,y)=>x<y?x:y);
    const latestTime=observedTime(latest);
    const cutoff=latestTime-7*86400000;
    const observations=d.__batch_keys||[];
    const meta=Object.fromEntries(d.__metadata||[]);
    // Read existing canonical product first_seen; do not modify the SQLite or its index.
    const firstSeenContext={db,d,shops,ids,compactMeta,compactV3:isV3,cjkPair,
      firstEqListed:Boolean(isV3&&rawIndex.first_eq_listed),cache:new Map(),detailDictionaries:null};
    const productFirstSeen=await readProductFirstSeen(firstSeenContext,cutoff);
    const count={products:0,current:0,ref:0,promos:0,newProducts:0,deals:0,stores:0,maxSavings:0};
    for(const s of shops){
      if(!s[8])continue;
      count.stores++;
      for(const p of s[11]){
        if(!(p[4]&1))continue;
        count.products++;
        if(p[4]&8)count.current++;
        if(p[4]&2)count.deals++;
        if(p[10])count.promos++;
        if(oldStoreNewProduct(s,p,cutoff,latestTime,productFirstSeen))count.newProducts++;
        if(p[5]>0)count.ref++;
        count.maxSavings=Math.max(count.maxSavings,money(p[6]));
      }
    }
    const publicMeta={
      ...meta,application:"FoodRadar",latest_batch:db.meta.batch,
      latest_processed_at:latest,baseline_processed_at:baseline,
      source_counts:{stores:shops.length,products:db.meta.counts?.links||count.products},
      published_searchable_products:count.products,
      published_searchable_stores:count.stores,
      active_products:count.products,current_verified_products:count.current,
      active_comparable_products:count.ref,
      seven_day_reference_products:count.ref,
      seven_day_verified_dates:[...new Set(times.map(x=>x.slice(0,10)))].sort(),
      seven_day_history_incomplete:false,active_platform_promotions:count.promos
    };
    const next={db,d,shops,ids,byId,byUuid,prices,latest,baseline,cutoff,
      observations,latestTime,meta:publicMeta,compactMeta,compactV3:isV3,cjkPair,
      productFirstSeen,sharedDescsPromise:null,sharedDescs:null,uuidChunkCache:new Map(),
      chunkCache:new Map(),histChunkCache:new Map(),
      summary:{
        stores:shops.filter(s=>newStore(s,cutoff,latest)).length,
        newProducts:count.newProducts,promotions:count.promos,
        maxSavings:count.maxSavings,deals:count.deals},
      cache:new Map(),detailDictionaries:null};
    const totalLinks=shops.reduce((n,s)=>n+(s[14]??s[11].length),0);
    if(db.meta.counts?.links!==totalLinks)
      throw Error("Incomplete compact relational inventory");
    state=next;
    return next;
  })().catch(e=>{loading=null;throw e;});
  return loading;
}
function observedTime(value){
  const t=String(value||"").trim().replace(" ","T");
  if(!t)return NaN;
  return Date.parse(/^\d{4}-\d{2}-\d{2}$/.test(t)?t+"T00:00:00+08:00":/Z$|[+-]\d{2}:?\d{2}$/.test(t)?t:t+"+08:00");
}
function oldStore(s,cutoff){
  const start=observedTime(s[9]);
  return Boolean(s[8]&&Number.isFinite(start)&&start<=cutoff);
}
// Only the existing original first_seen dates decide new-dish eligibility.
function oldStoreNewProduct(s,p,cutoff,latestTime,productFirstSeen){
  if(!oldStore(s,cutoff)||!(p[4]&1))return false;
  const first=productFirstSeen.get(p);
  return Number.isFinite(first)&&first>cutoff&&first<=latestTime;
}
async function readProductFirstSeen(d,cutoff){
  const result=new Map();
  // Recent product dates are needed for both all-products and old-store searches.
  const oldShops=d.shops.filter(s=>s[8]&&s[11].some(p=>p[4]&1));
  if(d.compactV3){
    if(d.firstEqListed){
      for(const s of oldShops){
        for(const p of s[11]){
          const date=observedTime(p[7]);
          if(Number.isFinite(date)&&date>cutoff)result.set(p,date);
        }
      }
      return result;
    }
    const byChunk=new Map();
    for(const s of oldShops){
      const id=Number(s[15]);
      if(!id)throw Error("Missing product first_seen source");
      if(!byChunk.has(id))byChunk.set(id,[]);
      byChunk.get(id).push(s);
    }
    const ids=[...byChunk.keys()];
    const firstExCol=2+V3_COL_NAMES.indexOf("first_ex");
    const ts=d.compactMeta.ts;
    for(let offset=0;offset<ids.length;offset+=8){
      const batch=ids.slice(offset,offset+8);
      const rows=await d.db.query("SELECT id,payload FROM shop_chunks WHERE id IN ("+batch.join(",")+")");
      const chunks=new Map(rows.map(row=>[Number(row.id),unpackShopChunkV3(unpack(row.payload),d.cjkPair)]));
      for(const id of batch){
        const chunk=chunks.get(id);
        if(!chunk)throw Error("Missing first_seen chunk "+id);
        for(const s of byChunk.get(id)){
          const record=chunk.recs[Number(s[16])];
          if(!record)throw Error("Missing first_seen store "+s[0]);
          const firstEx=colDecode(record[1][firstExCol],s[11].length);
          for(let i=0;i<s[11].length;i++){
            const ex=firstEx[i];
            const date=ex===0?observedTime(s[11][i][7]):
              (ex[0]==null||ex[0]<0?NaN:observedTime(ts[ex[0]]));
            if(Number.isFinite(date)&&date>cutoff)result.set(s[11][i],date);
          }
        }
      }
    }
    return result;
  }
  if(d.compactMeta){
    const byChunk=new Map();
    for(const s of oldShops){
      const id=Number(s[15]);
      if(!id)throw Error("Missing product first_seen source");
      if(!byChunk.has(id))byChunk.set(id,[]);
      byChunk.get(id).push(s);
    }
    const ids=[...byChunk.keys()];
    const firstColumn=2+DETAIL_COLS.indexOf("first");
    const ts=d.compactMeta.ts;
    for(let offset=0;offset<ids.length;offset+=8){
      const batch=ids.slice(offset,offset+8);
      const rows=await d.db.query("SELECT id,payload FROM shop_chunks WHERE id IN ("+batch.join(",")+")");
      const chunks=new Map(rows.map(row=>[Number(row.id),unpack(row.payload)]));
      for(const id of batch){
        const chunk=chunks.get(id);
        if(!chunk)throw Error("Missing first_seen chunk "+id);
        for(const s of byChunk.get(id)){
          const record=chunk[Number(s[16])];
          if(!record)throw Error("Missing first_seen store "+s[0]);
          const first=colDecode(record[1][firstColumn],s[11].length);
          for(let i=0;i<s[11].length;i++){
            const token=first[i];
            const date=token==null||token<0?NaN:observedTime(ts[token]);
            if(Number.isFinite(date)&&date>cutoff)result.set(s[11][i],date);
          }
        }
      }
    }
    return result;
  }
  // Legacy layout: read existing product records in batches, without writing any data.
  for(let offset=0;offset<oldShops.length;offset+=50){
    const batch=oldShops.slice(offset,offset+50);
    await warmShops(d,batch.map(s=>[s]));
    for(const s of batch){
      const {products}=await d.cache.get(Number(s[0]));
      for(const p of s[11]){
        const date=observedTime(products[Number(p[0])]?.first_seen);
        if(Number.isFinite(date)&&date>cutoff)result.set(p,date);
      }
    }
  }
  return result;
}
function newStore(s,cutoff,latest){
  const start=observedTime(s[9]);
  return Boolean(s[8]&&start>cutoff&&start<=observedTime(latest));
}
function decodedValue(col,v,d){
  if(col.endsWith("_uuid"))return uuid(v);
  if(col==="catalog_web"){
    const fields={};
    for(const entry of v||[]){
      const key=d.catalog_key?.[entry[0]];
      if(key===undefined)throw Error("Invalid catalog field key");
      fields[key]=JSON.parse(d["catalog:"+key]?.[entry[1]]||"null");
    }
    return JSON.stringify(fields);
  }
  return Array.isArray(d[col])&&Number.isInteger(v)?d[col][v]:v;
}
function productRow(row,cols,d){
  if(row.length===cols.length)return row;
  const pool=d.__catalog_templates_v1||[];
  const shared=["product_name","category","description"].map(k=>cols.indexOf(k));
  if(shared.some(i=>i<0)||!Number.isInteger(row[0])||!pool[row[0]])
    throw Error("Invalid shared product template reference");
  const out=new Array(cols.length),indices=cols.map((_,i)=>i).filter(i=>!shared.includes(i));
  if(row.length!==indices.length+1)throw Error("Invalid compressed product row width");
  shared.forEach((index,i)=>out[index]=pool[row[0]][i]);
  indices.forEach((index,i)=>out[index]=row[i+1]);
  return out;
}
function queryStoreKey(sid){return /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(sid)
  ?"X'"+sid.replace(/-/g,"")+"'":"'"+sid.replace(/'/g,"''")+"'";}
async function detailDictionaries(d){
  if(!d.detailDictionaries)d.detailDictionaries=d.db.query("SELECT key,payload FROM dictionary WHERE key NOT IN ('__cjk','product_name','category','shared_descs','__crawl_batches','__batch_keys','__metadata')")
    .then(entries=>{for(const entry of entries)d.d[entry.key]=unpack(entry.payload);})
    .catch(e=>{d.detailDictionaries=null;throw e;});
  return d.detailDictionaries;
}
async function ensureSharedDescs(d){
  if(d.sharedDescs)return d.sharedDescs;
  if(!d.sharedDescsPromise){
    d.sharedDescsPromise=d.db.query("SELECT payload FROM dictionary WHERE key='shared_descs'")
      .then(rows=>{
        d.sharedDescs=rows.length?unpackStringDict(unpack(rows[0].payload),d.cjkPair):[];
        return d.sharedDescs;
      })
      .catch(e=>{d.sharedDescsPromise=null;throw e;});
  }
  return d.sharedDescsPromise;
}
async function ensureUuidChunks(d,chunkIds){
  const needed=[...new Set(chunkIds.filter(id=>id>0&&!d.uuidChunkCache.has(id)))];
  if(!needed.length)return;
  const rows=await d.db.query("SELECT id,payload FROM uuid_chunks WHERE id IN ("+needed.join(",")+")");
  for(const r of rows)d.uuidChunkCache.set(Number(r.id),unpackUuids122(unpack(r.payload)));
}
function resolveSharedUuid(d,idx){
  const cid=Math.floor(idx/UUID_CHUNK_SIZE)+1;
  return d.uuidChunkCache.get(cid)[idx%UUID_CHUNK_SIZE];
}
function unpackUuidList(pack,expectedLen){
  if(pack[0]===0){
    const b=new Uint8Array(pack[1]),count=expectedLen??(b.length>>4),out=new Array(count);
    for(let i=0;i<count;i++)out[i]=uuid(b.subarray(i*16,i*16+16));
    return out;
  }
  return pack[1].map(u=>uuid(u));
}
function decodeCompactShop(d,s,record){
  const sid=d.ids.get(Number(s[0]));
  if(!record){
    return {sid,products:[],store:{store_uuid:sid,name:s[1],city:s[2],locality:s[3],
      latitude:s[4],longitude:s[5],rating:s[6],review_count:s[7],address:s[12],
      order_url:s[13],first_seen:s[9],last_seen:s[10],missing_streak:0,
      is_open:s[8]?1:0,status:s[8]?"active":"inactive"}};
  }
  const [stMeta,encodedCols]=record;
  const {ts,ptype,ev,pdir,avail,npromo,clabel,rprices}=d.compactMeta;
  const tok=(arr,idx)=>idx==null||idx<0?null:arr[idx];
  const store={store_uuid:sid,name:s[1],city:s[2],locality:s[3],latitude:s[4],
    longitude:s[5],rating:s[6],review_count:s[7],address:s[12],order_url:s[13],
    first_seen:tok(ts,stMeta[0]),last_seen:tok(ts,stMeta[1]),
    is_open:stMeta[2],status:stMeta[3]?"active":"inactive",
    missing_streak:stMeta[4]??0};
  const n=s[11].length;
  const puuids=unpackUuidList(encodedCols[0],n);
  const localUuids=unpackUuidList(encodedCols[1]);
  const cols={};
  for(let c=0;c<DETAIL_COLS.length;c++)cols[DETAIL_COLS[c]]=colDecode(encodedCols[c+2],n);
  const products=new Array(n);
  for(let i=0;i<n;i++){
    const pIdxRow=s[11][i],bf=cols.bflags[i];
    const cw=cols.cw_extra[i]?JSON.parse(cols.cw_extra[i]):{};
    const avFlag=(bf>>6)&3;
    if(avFlag===1)cw.is_available=true;else if(avFlag===2)cw.is_available=false;else if(avFlag===3)cw.is_available=null;
    const soFlag=(bf>>8)&3;
    if(soFlag===1)cw.is_sold_out=true;else if(soFlag===2)cw.is_sold_out=false;else if(soFlag===3)cw.is_sold_out=null;
    if(cols.cw_disp[i]!==-1)cw.display_original_price_cents=cols.cw_disp[i]===-2?null:cols.cw_disp[i][0];
    if(cols.cw_npromo[i]!==-1)cw.native_promo_type=cols.cw_npromo[i]===-2?null:npromo[cols.cw_npromo[i]];
    if(cols.cw_avail[i]!==-1)cw.availability_state=cols.cw_avail[i]===-2?null:avail[cols.cw_avail[i]];
    if(cols.cw_clabel[i]!==-1)cw.cart_promo_label=cols.cw_clabel[i]===-2?null:clabel[cols.cw_clabel[i]];
    if(cols.cw_puuid[i]!==-1)cw.promotion_uuid=cols.cw_puuid[i]===-2?null:localUuids[cols.cw_puuid[i]];
    if(cols.cw_cuuid[i]!==-1)cw.cart_campaign_uuid=cols.cw_cuuid[i]===-2?null:localUuids[cols.cw_cuuid[i]];
    let secArr=undefined;
    if(cols.cw_secs[i]!==-1){secArr=cols.cw_secs[i]===-2?null:cols.cw_secs[i].map(u=>localUuids[u]);cw.section_uuids=secArr;}
    if(cols.cw_subsecs[i]!==-1){
      cw.subsection_uuids=cols.cw_subsecs[i]===-2?null:cols.cw_subsecs[i]===-3?(secArr?[...secArr]:[]):cols.cw_subsecs[i].map(u=>localUuids[u]);
    }
    const rawUrl=cols.order_url[i];
    const pUrl=rawUrl===null?store.order_url:Array.isArray(rawUrl)?null:shortUrlDec(rawUrl);
    const pPrice=numDec(cols.price[i]);
    const rawEff=cols.eff_p[i];
    const pEff=rawEff===null?pPrice:rawEff===-1?null:numDec(rawEff[0]);
    products[i]={
      product_uuid:puuids[i],
      product_name:pIdxRow[1]<0?null:d.d.product_name[pIdxRow[1]],
      category:pIdxRow[2]<0?null:d.d.category[pIdxRow[2]],
      description:cols.desc[i],
      price:pPrice,
      quantity:cols.qty[i],
      promo_type:tok(ptype,cols.ptype[i]),
      effective_price:pEff,
      order_url:pUrl,
      first_seen:tok(ts,cols.first[i]),
      last_seen:tok(ts,cols.last[i]),
      listing_started_at:tok(ts,cols.listed[i]),
      status:(bf&1)?"active":"inactive",
      missing_streak:cols.mstreak[i],
      recent_prices:tok(rprices,cols.rprices[i]),
      price_novel_vs_previous_3:(bf>>11)&1,
      is_open:(bf>>1)&1,
      delivery_available:(bf>>2)&1,
      is_price_drop:(bf>>3)&1,
      is_price_deal:(bf>>10)&1,
      seven_day_is_price_deal:(bf>>4)&1,
      archive_is_price_deal:(bf>>5)&1,
      price_evidence_status:tok(ev,cols.ev_status[i]),
      reference_price:numDec(cols.ref_p[i]),
      discount_amount:numDec(cols.d_amt[i]),
      discount_pct:numDec(cols.d_pct[i]),
      price_direction:tok(pdir,cols.pdir[i]),
      price_change_amount:numDec(cols.pchg_amt[i]),
      price_change_percent:numDec(cols.pchg_pct[i]),
      seven_day_reference_price:numDec(cols.sd_ref[i]),
      seven_day_discount_pct:numDec(cols.sd_pct[i]),
      seven_day_discount_amount:numDec(cols.sd_amt[i]),
      archive_reference_price:numDec(cols.ar_ref[i]),
      archive_discount_pct:numDec(cols.ar_pct[i]),
      archive_discount_amount:numDec(cols.ar_amt[i]),
      archive_evidence_count:cols.ar_cnt[i],
      menu_quote_price:numDec(cols.mq_p[i]),
      menu_quote_effective_price:numDec(cols.mq_eff[i]),
      menu_quote_promo_type:tok(ptype,cols.mq_ptype[i]),
      menu_quote_quantity:cols.mq_qty[i],
      verified_discount_pct:numDec(cols.vd_pct[i]),
      catalog_web:JSON.stringify(cw)
    };
  }
  return {store,products,sid};
}
const V3_COL_NAMES=[
  "local_map","desc_refs","price_ex","mq_p_ex","mq_eff_ex","eff_p",
  "qty_ex","mq_qty_ex","ptype_ex","mq_ptype_ex","order_url","first_ex","listed_ex",
  "last","mstreak","rprices","bflags","ev_status","ref_p","sd_ref",
  "sd_pct_ex","sd_amt_ex","d_pct_ex","d_amt_ex","pdir","pchg_amt","pchg_pct",
  "ar_ref","ar_pct","ar_amt","ar_cnt","vd_pct_ex",
  "cw_disp","cw_npromo","cw_avail","cw_clabel","cw_puuid","cw_cuuid",
  "sec_combos","cw_secs","cw_subsecs","cw_extra"
];
function popcountBytes(bytes){
  let c=0;
  for(let i=0;i<bytes.length;i++){let x=bytes[i];while(x){x&=x-1;c++;}}
  return c;
}
function unpackShopChunkV3(rawChunk,cjkPair){
  const [seqPack,repPack,descPack,recs]=rawChunk;
  const seqUuids=unpackUuids122(seqPack);
  const repUuids=unpackUuids122(repPack);
  const chunkDescs=unpackStringDict(descPack,cjkPair);
  const seqOffsets=new Array(recs.length);
  let seqOff=0;
  for(let i=0;i<recs.length;i++){
    seqOffsets[i]=seqOff;
    seqOff+=popcountBytes(new Uint8Array(recs[i][1][0]));
  }
  return {seqUuids,repUuids,chunkDescs,recs,seqOffsets};
}
function collectNeededUuidChunkIdsV3(chunk,pos){
  const nRep=chunk.repUuids.length,needed=[];
  const colsRaw=chunk.recs[pos][1];
  const nonseqBytes=new Uint8Array(colsRaw[1]);
  let i=0;
  while(i<nonseqBytes.length){
    let v=0,sh=0;
    for(;;){const b=nonseqBytes[i++];v|=(b&0x7f)<<sh;if(!(b&0x80))break;sh+=7;}
    if(v>=nRep)needed.push(Math.floor((v-nRep)/UUID_CHUNK_SIZE)+1);
  }
  const lmapCol=colsRaw[2];
  if(lmapCol[0]===0){for(const v of lmapCol[1])if(v>=nRep)needed.push(Math.floor((v-nRep)/UUID_CHUNK_SIZE)+1);}
  else if(lmapCol[0]===1&&lmapCol[1]>=nRep)needed.push(Math.floor((lmapCol[1]-nRep)/UUID_CHUNK_SIZE)+1);
  else if(lmapCol[0]===2){let acc=0;for(const d of lmapCol[1]){acc+=d;if(acc>=nRep)needed.push(Math.floor((acc-nRep)/UUID_CHUNK_SIZE)+1);}}
  else if(lmapCol[0]===6){if(lmapCol[1][0]>=nRep)needed.push(Math.floor((lmapCol[1][0]-nRep)/UUID_CHUNK_SIZE)+1);for(const v of lmapCol[1][2])if(v>=nRep)needed.push(Math.floor((v-nRep)/UUID_CHUNK_SIZE)+1);}
  return needed;
}
function decodeCompactShopV3(d,s,chunk,pos){
  const sid=d.ids.get(Number(s[0]));
  if(!chunk){
    return {sid,products:[],store:{store_uuid:sid,name:s[1],city:s[2],locality:s[3],
      latitude:s[4],longitude:s[5],rating:s[6],review_count:s[7],address:s[12],
      order_url:s[13],first_seen:s[9],last_seen:s[10],missing_streak:0,
      is_open:s[8]?1:0,status:s[8]?"active":"inactive"}};
  }
  const [stMeta,colsRaw]=chunk.recs[pos];
  const {ts,ptype,ev,pdir,avail,npromo,clabel}=d.compactMeta;
  const tok=(arr,idx)=>idx==null||idx<0?null:arr[idx];
  const store={store_uuid:sid,name:s[1],city:s[2],locality:s[3],latitude:s[4],
    longitude:s[5],rating:s[6],review_count:s[7],address:s[12],order_url:s[13],
    first_seen:tok(ts,stMeta[0]),last_seen:tok(ts,stMeta[1]),
    is_open:stMeta[2],status:stMeta[3]?"active":"inactive",
    missing_streak:stMeta[4]??0};
  const n=s[11].length,nRep=chunk.repUuids.length;
  const isSeq=new Uint8Array(colsRaw[0]);
  const seqCnt=popcountBytes(isSeq),nonSeqCnt=n-seqCnt;
  const nonSeqRefs=leb128Decode(new Uint8Array(colsRaw[1]),nonSeqCnt);
  let seqCursor=chunk.seqOffsets[pos],nonSeqCursor=0;
  const puuids=new Array(n);
  for(let i=0;i<n;i++){
    if((isSeq[i>>3]>>(i&7))&1)puuids[i]=chunk.seqUuids[seqCursor++];
    else{
      const r=nonSeqRefs[nonSeqCursor++];
      puuids[i]=r<nRep?chunk.repUuids[r]:resolveSharedUuid(d,r-nRep);
    }
  }
  const cols={};
  let rawIdx=2;
  for(const cname of V3_COL_NAMES){
    if(cname==="sec_combos"){cols.sec_combos=colsRaw[rawIdx++];continue;}
    if(cname==="local_map"){cols.local_map=colsRaw[rawIdx++];continue;}
    cols[cname]=colDecode(colsRaw[rawIdx++],n);
  }
  let maxLocalIdx=-1;
  for(let i=0;i<n;i++){
    if(cols.cw_puuid[i]>=0)maxLocalIdx=Math.max(maxLocalIdx,cols.cw_puuid[i]);
    if(cols.cw_cuuid[i]>=0)maxLocalIdx=Math.max(maxLocalIdx,cols.cw_cuuid[i]);
    const sc=cols.sec_combos[cols.cw_secs[i]];
    if(typeof sc==="number"&&sc>=0)maxLocalIdx=Math.max(maxLocalIdx,sc);
    else if(Array.isArray(sc))for(const u of sc)maxLocalIdx=Math.max(maxLocalIdx,u);
    const sub=cols.cw_subsecs[i];
    if(Array.isArray(sub))for(const u of sub)maxLocalIdx=Math.max(maxLocalIdx,u);
  }
  const lmapCount=maxLocalIdx+1;
  const lmapDecoded=lmapCount>0?colDecode(cols.local_map,lmapCount):[];
  const localUuids=lmapDecoded.map(r=>r<nRep?chunk.repUuids[r]:resolveSharedUuid(d,r-nRep));
  const sharedDescs=d.sharedDescs||[];
  const products=new Array(n);
  for(let i=0;i<n;i++){
    const pIdxRow=s[11][i],bf=cols.bflags[i],pr=d.prices.get(Number(pIdxRow[3]));
    const cw=cols.cw_extra[i]?JSON.parse(cols.cw_extra[i]):{};
    const avFlag=(bf>>6)&3;
    if(avFlag===1)cw.is_available=true;else if(avFlag===2)cw.is_available=false;else if(avFlag===3)cw.is_available=null;
    const soFlag=(bf>>8)&3;
    if(soFlag===1)cw.is_sold_out=true;else if(soFlag===2)cw.is_sold_out=false;else if(soFlag===3)cw.is_sold_out=null;
    if(cols.cw_disp[i]!==-1)cw.display_original_price_cents=cols.cw_disp[i]===-2?null:decompactCents(cols.cw_disp[i][0]);
    if(cols.cw_npromo[i]!==-1)cw.native_promo_type=cols.cw_npromo[i]===-2?null:npromo[cols.cw_npromo[i]];
    if(cols.cw_avail[i]!==-1)cw.availability_state=cols.cw_avail[i]===-2?null:avail[cols.cw_avail[i]];
    if(cols.cw_clabel[i]!==-1)cw.cart_promo_label=cols.cw_clabel[i]===-2?null:clabel[cols.cw_clabel[i]];
    if(cols.cw_puuid[i]!==-1)cw.promotion_uuid=cols.cw_puuid[i]===-2?null:localUuids[cols.cw_puuid[i]];
    if(cols.cw_cuuid[i]!==-1)cw.cart_campaign_uuid=cols.cw_cuuid[i]===-2?null:localUuids[cols.cw_cuuid[i]];
    let secArr=undefined;
    const secCombo=cols.sec_combos[cols.cw_secs[i]];
    if(secCombo!==-1){
      if(secCombo===-2){secArr=null;}
      else if(typeof secCombo==="number"){secArr=[localUuids[secCombo]];}
      else{secArr=secCombo.map(u=>localUuids[u]);}
      cw.section_uuids=secArr;
    }
    if(cols.cw_subsecs[i]!==-1){
      cw.subsection_uuids=cols.cw_subsecs[i]===-2?null:cols.cw_subsecs[i]===-3?(secArr?[...secArr]:[]):cols.cw_subsecs[i].map(u=>localUuids[u]);
    }
    const dr=cols.desc_refs[i];
    const desc=dr===-1?null:dr===-2?"":dr>=0?sharedDescs[dr]:chunk.chunkDescs[-dr-3];
    const pPrice=cols.price_ex[i]===0?Number(pr.original_cents)/100:decompactFloat(cols.price_ex[i][0]);
    const mqPrice=cols.mq_p_ex[i]===0?pPrice:decompactFloat(cols.mq_p_ex[i][0]);
    const hasVprice=pIdxRow[12]!==null;
    const mqEff=cols.mq_eff_ex[i]===0?(hasVprice?Number(pr.effective_cents)/100:null):decompactFloat(cols.mq_eff_ex[i][0]);
    const ep=cols.eff_p[i];
    const pEff=ep===0?pPrice:ep===-1?null:ep===1?mqEff:decompactFloat(ep[0]);
    const qty=cols.qty_ex[i]===0?Number(pr.quantity):cols.qty_ex[i][0];
    const mqQty=cols.mq_qty_ex[i]===0?(hasVprice?Number(pr.quantity):null):cols.mq_qty_ex[i][0];
    const ptypeStr=cols.ptype_ex[i]===0?pr.promotion:tok(ptype,cols.ptype_ex[i][0]);
    const mqPtypeStr=cols.mq_ptype_ex[i]===0?ptypeStr:tok(ptype,cols.mq_ptype_ex[i][0]);
    const rawUrl=cols.order_url[i];
    const pUrl=rawUrl===null?store.order_url:Array.isArray(rawUrl)?null:shortUrlDec(rawUrl);
    const firstSeen=cols.first_ex[i]===0?pIdxRow[7]:tok(ts,cols.first_ex[i][0]);
    const listedAt=cols.listed_ex[i]===0?pIdxRow[7]:tok(ts,cols.listed_ex[i][0]);
    const rpRaw=cols.rprices[i];
    const rpricesStr=rpRaw===-1?null:rpRaw===1?"[]":rpRaw===0?`[${Number.isInteger(pPrice)?pPrice.toFixed(1):pPrice}]`:String(rpRaw);
    const refP=cols.ref_p[i]===-99?pPrice:decompactFloat(cols.ref_p[i]);
    const sdRef=cols.sd_ref[i]===-99?refP:cols.sd_ref[i]===-98?pPrice:decompactFloat(cols.sd_ref[i]);
    const sdPct=cols.sd_pct_ex[i]===0?pIdxRow[5]:numDec(cols.sd_pct_ex[i][0]);
    const sdAmt=cols.sd_amt_ex[i]===0?pIdxRow[6]:numDec(cols.sd_amt_ex[i][0]);
    const dPct=cols.d_pct_ex[i]===0?sdPct:numDec(cols.d_pct_ex[i][0]);
    const dAmt=cols.d_amt_ex[i]===0?sdAmt:numDec(cols.d_amt_ex[i][0]);
    const evStr=tok(ev,cols.ev_status[i]);
    let vdPct;
    if(cols.vd_pct_ex[i]!==0){vdPct=numDec(cols.vd_pct_ex[i][0]);}
    else if(evStr!=="VERIFIED_MENU"){vdPct=0;}
    else if(cw.display_original_price_cents>0&&mqEff>0){const dc=cw.display_original_price_cents/100;vdPct=((dc-mqEff)*100)/dc;}
    else if(pPrice>0&&pEff>0&&pEff<pPrice){vdPct=((pPrice-pEff)*100)/pPrice;}
    else{vdPct=0;}

    products[i]={
      product_uuid:puuids[i],
      product_name:pIdxRow[1]<0?null:d.d.product_name[pIdxRow[1]],
      category:pIdxRow[2]<0?null:d.d.category[pIdxRow[2]],
      description:desc,
      price:pPrice,
      quantity:qty,
      promo_type:ptypeStr,
      effective_price:pEff,
      order_url:pUrl,
      first_seen:firstSeen,
      last_seen:tok(ts,cols.last[i]),
      listing_started_at:listedAt,
      status:(bf&1)?"active":"inactive",
      missing_streak:cols.mstreak[i],
      recent_prices:rpricesStr,
      price_novel_vs_previous_3:(bf>>11)&1,
      is_open:(bf>>1)&1,
      delivery_available:(bf>>2)&1,
      is_price_drop:(bf>>3)&1,
      is_price_deal:(bf>>10)&1,
      seven_day_is_price_deal:(bf>>4)&1,
      archive_is_price_deal:(bf>>5)&1,
      price_evidence_status:evStr,
      reference_price:refP,
      discount_amount:dAmt,
      discount_pct:dPct,
      price_direction:tok(pdir,cols.pdir[i]),
      price_change_amount:numDec(cols.pchg_amt[i]),
      price_change_percent:numDec(cols.pchg_pct[i]),
      seven_day_reference_price:sdRef,
      seven_day_discount_pct:sdPct,
      seven_day_discount_amount:sdAmt,
      archive_reference_price:numDec(cols.ar_ref[i]),
      archive_discount_pct:numDec(cols.ar_pct[i]),
      archive_discount_amount:numDec(cols.ar_amt[i]),
      archive_evidence_count:cols.ar_cnt[i],
      menu_quote_price:mqPrice,
      menu_quote_effective_price:mqEff,
      menu_quote_promo_type:mqPtypeStr,
      menu_quote_quantity:mqQty,
      verified_discount_pct:vdPct,
      catalog_web:JSON.stringify(cw)
    };
  }
  return {store,products,sid};
}
async function ensureShopChunks(d,chunkIds){
  const needed=[...new Set(chunkIds.filter(id=>id>0&&!d.chunkCache.has(id)))];
  if(needed.length){
    const rows=await d.db.query("SELECT id,payload FROM shop_chunks WHERE id IN ("+needed.join(",")+")");
    for(const r of rows){
      const raw=unpack(r.payload);
      d.chunkCache.set(Number(r.id),d.compactV3?unpackShopChunkV3(raw,d.cjkPair):raw);
    }
    while(d.chunkCache.size>24)d.chunkCache.delete(d.chunkCache.keys().next().value);
  }
}
// A result page may contain 50 shops. Fetch those immutable rows in one SQL
// statement instead of serialising 50 separate cross-origin SQLite queries.
const SHOP_CACHE_LIMIT=110;
function decodeShop(d,s,payload){
  const sid=d.ids.get(Number(s[0]));
  const [storeValues,rawRows]=unpack(payload);
  const sc=d.d.__store_columns,pc=d.d.__product_columns;
  const store=Object.fromEntries(sc.map((k,i)=>[k,decodedValue(k,storeValues[i],d.d)]));
  store.store_uuid=sid;
  const products=rawRows.map(row=>{
    const values=productRow(row,pc,d.d);
    return Object.fromEntries(pc.map((k,i)=>[k,decodedValue(k,values[i],d.d)]));
  });
  if(products.length!==s[11].length)throw Error("Per-shop SKU count changed");
  return {store,products,sid};
}
async function warmShops(d,pairs){
  const unique=new Map(pairs.map(([s])=>[Number(s[0]),s]));
  const missing=[...unique.values()].filter(s=>!d.cache.has(Number(s[0])));
  if(!missing.length)return;
  if(d.compactMeta){
    await Promise.all([
      ensureShopChunks(d,missing.map(s=>Number(s[15]||0))),
      d.compactV3?ensureSharedDescs(d):Promise.resolve()
    ]);
    if(d.compactV3){
      const uuidCids=[];
      for(const s of missing){
        const cid=Number(s[15]||0),pos=Number(s[16]||0);
        if(cid>0){
          const chunk=d.chunkCache.get(cid);
          if(!chunk||!chunk.recs[pos])throw Error("Missing compact store chunk "+s[0]);
          uuidCids.push(...collectNeededUuidChunkIdsV3(chunk,pos));
        }
      }
      await ensureUuidChunks(d,uuidCids);
    }
    for(const s of missing){
      const id=Number(s[0]),cid=Number(s[15]||0),pos=Number(s[16]||0);
      const chunk=cid>0?d.chunkCache.get(cid):null;
      if(d.compactV3){
        if(cid>0&&(!chunk||!chunk.recs[pos]))throw Error("Missing compact store chunk "+id);
        d.cache.set(id,Promise.resolve(decodeCompactShopV3(d,s,chunk,pos)));
      }else{
        if(cid>0&&(!chunk||!chunk[pos]))throw Error("Missing compact store chunk "+id);
        d.cache.set(id,Promise.resolve(decodeCompactShop(d,s,cid>0?chunk[pos]:null)));
      }
    }
    while(d.cache.size>SHOP_CACHE_LIMIT)d.cache.delete(d.cache.keys().next().value);
    return;
  }
  await detailDictionaries(d);
  const keys=missing.map(s=>queryStoreKey(d.ids.get(Number(s[0]))));
  const records=await d.db.query("SELECT lower(hex(store)) AS shop_key,payload FROM shop_state WHERE store IN ("+keys.join(",")+")");
  const results=new Map(records.map(r=>[String(r.shop_key),r.payload]));
  if(results.size!==missing.length)throw Error("Missing canonical batch store data");
  for(const s of missing){
    const id=Number(s[0]),payload=results.get(d.ids.get(id).replace(/-/g,"").toLowerCase());
    if(!payload)throw Error("Missing canonical store "+id);
    d.cache.set(id,Promise.resolve(decodeShop(d,s,payload)));
  }
  while(d.cache.size>SHOP_CACHE_LIMIT)d.cache.delete(d.cache.keys().next().value);
}
async function readShop(s){
  const d=await load(),id=Number(s[0]);
  if(d.cache.has(id))return d.cache.get(id);
  const pending=(async()=>{
    if(d.compactMeta){
      const cid=Number(s[15]||0),pos=Number(s[16]||0);
      if(cid<=0)return d.compactV3?decodeCompactShopV3(d,s,null,0):decodeCompactShop(d,s,null);
      await Promise.all([
        ensureShopChunks(d,[cid]),
        d.compactV3?ensureSharedDescs(d):Promise.resolve()
      ]);
      const chunk=d.chunkCache.get(cid);
      if(d.compactV3){
        if(!chunk||!chunk.recs[pos])throw Error("Missing canonical store");
        await ensureUuidChunks(d,collectNeededUuidChunkIdsV3(chunk,pos));
        return decodeCompactShopV3(d,s,chunk,pos);
      }
      if(!chunk||!chunk[pos])throw Error("Missing canonical store");
      return decodeCompactShop(d,s,chunk[pos]);
    }
    const key=queryStoreKey(d.ids.get(id));
    const [,records]=await Promise.all([detailDictionaries(d),d.db.query("SELECT payload FROM shop_state WHERE store="+key)]);
    if(records.length!==1)throw Error("Missing canonical store");
    return decodeShop(d,s,records[0].payload);
  })();
  d.cache.set(id,pending);
  while(d.cache.size>SHOP_CACHE_LIMIT)d.cache.delete(d.cache.keys().next().value);
  try{return await pending;}catch(e){d.cache.delete(id);throw e;}
}
function productCard(s,p,product,store,d,location){
  const catalog=JSON.parse(product.catalog_web||"{}");
  const native=product.price_evidence_status==="VERIFIED_MENU";
  const raw=money(product.menu_quote_price||product.price);
  const verified=native?money(product.menu_quote_effective_price):0;
  const effective=verified>0?verified:raw;
  const current=(store.last_seen===d.latest&&product.last_seen===d.latest&&
    Number(store.is_open)===1&&Number(product.is_open)===1&&native);
  const available=current&&Number(product.delivery_available)===1&&
    catalog.is_sold_out!==true&&catalog.is_available!==false;
  const present=available&&money(product.price)>0;
  const reference=money(product.seven_day_reference_price);
  const pct=current?money(product.seven_day_discount_pct):0;
  const drop=current&&pct>0&&reference>effective;
  const ptype=product.menu_quote_promo_type||product.promo_type;
  const platform=native&&money(product.verified_discount_pct)>0&&
    (/^買[0-9]+送[0-9]+$/.test(String(ptype||""))||ptype==="直接折價");
  const latitude=store.latitude,longitude=store.longitude;
  return {
    product_id:product.product_uuid,product_uuid:product.product_uuid,
    store_id:d.ids.get(Number(s[0])),store_uuid:d.ids.get(Number(s[0])),
    store_name:store.name,product_name:product.product_name,
    category_name:product.category,description:product.description,
    display_original_price:Number.isInteger(catalog.display_original_price_cents)?
      catalog.display_original_price_cents/100:null,
    native_promo_type:catalog.native_promo_type,promotion_uuid:catalog.promotion_uuid,
    cart_campaign_uuid:catalog.cart_campaign_uuid,cart_promo_label:catalog.cart_promo_label,
    is_available:catalog.is_available,is_sold_out:catalog.is_sold_out,
    availability_state:catalog.availability_state,category_uuids:catalog.section_uuids||[],
    price:raw>0?raw:money(product.price),
    quantity:Number(product.menu_quote_quantity||product.quantity||1),
    promo_type:ptype,eff_price:verified||null,effective_price:verified||null,
    verified_discount_pct:native?money(product.verified_discount_pct):0,
    price_evidence_status:product.price_evidence_status,
    order_action_url:product.order_url||store.order_url,
    rating_value:store.rating,review_count:Number(store.review_count||0),
    locality:store.locality,street_address:store.address,city:store.city,
    latitude,longitude,
    crawled_time:product.last_seen||d.latest,first_seen:product.first_seen,
    listing_started_at:product.listing_started_at||product.first_seen,
    store_first_seen:store.first_seen||s[9],
    original_price:drop?reference:effective,
    reference_price:money(product.reference_price)>0?Number(product.reference_price):null,
    seven_day_reference_price:reference>0?reference:null,
    is_new_price_drop:Number(present&&Number(product.is_price_drop)===1),
    is_verified_delivery_deal:Boolean(drop&&present),
    archive_reference_price:present?money(product.archive_reference_price):0,
    archive_discount_pct:present?money(product.archive_discount_pct):0,
    archive_savings_amount:present?money(product.archive_discount_amount):0,
    archive_evidence_count:present?Number(product.archive_evidence_count||0):0,
    archive_is_price_deal:present?Number(product.archive_is_price_deal||0):0,
    current_price:effective,price_direction:product.price_direction||"unknown",
    price_change_amount:money(product.price_change_amount),
    price_change_percent:money(product.price_change_percent),
    is_price_drop:Number(drop),discount_pct:drop?pct:0,
    savings_amount:drop?money(product.seven_day_discount_amount):0,
    is_price_deal:Number(drop&&Number(product.seven_day_is_price_deal)===1),
    is_current_price_observation:Boolean(present),
    is_current_menu_observation:Boolean(current),
    is_menu_catalog_available:true,delivery_available:current?Boolean(present):null,
    status:product.status,is_open:1,
    distance_km:location?.enabled?distance(Number(location.latitude),Number(location.longitude),
      Number(latitude),Number(longitude)):null
  };
}
function matchProduct(d,s,p,opts){
  if(!s[8]||!(p[4]&1)||!nearby(s,opts.location))return false;
  if(opts.city&&opts.city!=="全部"&&!String(s[2]||"").includes(opts.city))return false;
  const category=d.d.category?.[Number(p[2])]||"";
  if(opts.category&&opts.category!=="全部"&&!category.includes(opts.category))return false;
  const words=String(opts.keyword||"").trim().split(/\s+/).filter(Boolean);
  if(words.length){
    const hay=norm([d.d.product_name?.[Number(p[1])],category,s[1],s[3],s[12]].join(" "));
    if(!words.every(w=>hay.includes(norm(w))))return false;
  }
  if(opts.kind==="discounts"||opts.promoType==="實質降價30"){
    if(!(p[4]&2)||money(p[5])<money(opts.minDiscount||30)||
      money(p[6])<money(opts.minSavings||0))return false;
  }else if(opts.kind==="newProducts"){
    if(!oldStoreNewProduct(s,p,d.cutoff,d.latestTime,d.productFirstSeen))return false;
  }else if(opts.kind==="promos"){
    if(!p[10])return false;
    if(opts.promoType==="平台優惠"&&!p[9])return false;
    if(opts.promoType==="買一送一"&&(!p[9]||!/^買[0-9]+送[0-9]+$/.test(String(p[11]||""))))return false;
    if(opts.promoType==="折"&&(!p[9]||p[11]!=="直接折價"))return false;
    if(["半價","加1元","多入"].includes(opts.promoType))return false;
  }else if(opts.kind==="global"&&opts.sort==="promo_only"&&!p[10])return false;
  return true;
}
const nameCollator=new Intl.Collator("zh-TW-u-co-stroke",{numeric:true,sensitivity:"base"});
function compareKnown(a,b,dir){
  const valid=x=>x!==null&&x!==undefined&&Number.isFinite(x);
  if(!valid(a)||!valid(b))return valid(a)?-1:valid(b)?1:0;
  return dir*(a-b);
}
function sortPrice(d,s,p){
  if(p.length>12)return p[12];
  const key=s[0]+":"+p[0];
  if(d.sortUnitPrice?.has(key))return d.sortUnitPrice.get(key);
  const t=priceOf(d,p),v=Number(t?.effective_cents);
  return v>0?v:null;
}
// The shared price term is not necessarily a verified menu quote. Explicit
// unit-price sorts must use the same verified value shown on the product card.
async function preparePriceSort(d,pairs,opts){
  if(d.compactMeta||!/^price_(asc|desc)$/.test(opts.sort||""))return;
  d.sortUnitPrice ||= new Map();
  const groups=new Map();
  for(const [s,p] of pairs){
    const key=s[0]+":"+p[0];
    if(d.sortUnitPrice.has(key))continue;
    if(!groups.has(s[0]))groups.set(s[0],[]);
    groups.get(s[0]).push([s,p]);
  }
  const shops=[...groups.values()];
  for(let i=0;i<shops.length;i+=35){
    const batch=shops.slice(i,i+35);
    await warmShops(d,batch.map(g=>g[0]));
    for(const g of batch){
      const {products}=await readShop(g[0][0]);
      for(const [s,p] of g){
        const item=products[Number(p[0])];
        if(!item)throw Error("Missing canonical product ordinal");
        const value=Number(item.menu_quote_effective_price);
        d.sortUnitPrice.set(s[0]+":"+p[0],item.price_evidence_status==="VERIFIED_MENU"&&value>0?value*100:null);
      }
    }
  }
}
function discountForSort(d,s,p,kind){
  const historical=money(p[5]);
  if(kind==="discounts")return historical;
  const platform=p[9]?(p.length>13?p[13]:d.sortPromoPct?.get(s[0]+":"+p[0])):0;
  return Math.max(historical,Number(platform)||0);
}
// Read exact verified platform discounts only for candidates and only on
// discount sorts. Do not guess from promotion text or rewrite the database.
async function prepareDiscountSort(d,pairs,opts){
  if(d.compactMeta||!/^discount_(asc|desc)$/.test(opts.sort||"")||opts.kind==="discounts"||opts.promoType==="實質降價30")return;
  d.sortPromoPct ||= new Map();
  const groups=new Map();
  for(const [s,p] of pairs){
    const key=s[0]+":"+p[0];
    if(!p[9]||d.sortPromoPct.has(key))continue;
    if(!groups.has(s[0]))groups.set(s[0],[]);
    groups.get(s[0]).push([s,p]);
  }
  const shops=[...groups.values()];
  for(let i=0;i<shops.length;i+=35){
    const batch=shops.slice(i,i+35);
    await warmShops(d,batch.map(g=>g[0]));
    for(const g of batch){
      const {products}=await readShop(g[0][0]);
      for(const [s,p] of g){
        const item=products[Number(p[0])];
        d.sortPromoPct.set(s[0]+":"+p[0],item?.price_evidence_status==="VERIFIED_MENU"?money(item.verified_discount_pct):0);
      }
    }
  }
}
function compareProducts(d,a,b,sort,kind){
  const [s,p]=a,[t,q]=b;
  const o=sort||(kind==="discounts"?"discount_desc":kind==="promos"?"price_asc":
    kind==="newProducts"?"new_desc":"price_asc");
  const dir=o.endsWith("_asc")?1:-1;
  let n=0;
  if(o==="discount_desc"||o==="discount_asc")n=compareKnown(discountForSort(d,s,p,kind),discountForSort(d,t,q,kind),dir);
  else if(o==="savings_desc"||o==="savings_asc")n=dir*(money(p[6])-money(q[6]));
  else if(o==="price_asc"||o==="price_desc")n=compareKnown(sortPrice(d,s,p),sortPrice(d,t,q),dir);
  else if(o==="new_desc"||o==="new_asc")n=compareKnown(kind==="newProducts"?d.productFirstSeen.get(p):observedTime(p[7]),kind==="newProducts"?d.productFirstSeen.get(q):observedTime(q[7]),dir);
  else if(o==="promo_first")n=Number(q[10])-Number(p[10]);
  else if(o==="rating_asc"||o==="rating_desc")n=dir*(money(s[6])-money(t[6]));
  else if(o==="store_name_asc"||o==="store_name_desc")n=dir*nameCollator.compare(String(s[1]||""),String(t[1]||""));
  else if(o==="name_asc"||o==="product_name_asc"||o==="product_name_desc")n=dir*nameCollator.compare(String(d.d.product_name?.[p[1]]||""),String(d.d.product_name?.[q[1]]||""));
  return n||money(t[6])-money(s[6])||Number(s[0])-Number(t[0])||p[0]-q[0];
}
export async function discountCount(opts={}){
  const d=await load();
  let total=0;
  const filter={...opts,kind:"discounts"};
  for(const s of d.shops)for(const p of s[11])
    if(matchProduct(d,s,p,filter))total++;
  return total;
}
export async function searchProductsPage(opts={}){
  const d=await load(),page=Math.max(1,Math.floor(Number(opts.page)||1));
  const size=Math.max(1,Math.min(50,Math.floor(Number(opts.pageSize)||50)));
  const found=[];
  for(const s of d.shops)for(const p of s[11])if(matchProduct(d,s,p,opts))found.push([s,p]);
  const priceRange=["newProducts","global"].includes(opts.kind)&&/^(0-100|100-200|200-500|500-)$/.test(opts.priceRange||"")?opts.priceRange:null;
  await preparePriceSort(d,found,priceRange?{...opts,sort:"price_asc"}:opts);
  if(priceRange){
    const [lo,hi]=priceRange.split("-");
    const min=Number(lo)*100,max=hi===""?Infinity:Number(hi)*100;
    let write=0;
    for(const pair of found){
      const value=sortPrice(d,pair[0],pair[1]);
      if(Number.isFinite(value)&&value>0&&value>=min&&value<max)found[write++]=pair;
    }
    found.length=write;
  }
  await prepareDiscountSort(d,found,opts);
  const sortKind=opts.promoType==='實質降價30'?'discounts':opts.kind;
  found.sort((a,b)=>compareProducts(d,a,b,opts.sort,sortKind));
  if(typeof opts.onCount==="function"&&(!opts.shouldCount||opts.shouldCount()))opts.onCount(found.length);
  const pagePairs=found.slice((page-1)*size,page*size);
  await warmShops(d,pagePairs);
  const rows=await Promise.all(pagePairs.map(async([s,p])=>{
    const {products,store}=await readShop(s);
    const product=products[Number(p[0])];
    if(!product)throw Error("Missing canonical product ordinal");
    const card=productCard(s,p,product,store,d,opts.location);
    if(opts.kind==="newProducts")card.listing_started_at=card.first_seen;
    return card;
  }));
  if(sortKind==="discounts"){
    // Only read history for visible deals, in one grouped query; never scan all SKUs.
    try{
      const history=await pageHistoryGroups(d,pagePairs.map(([s])=>s));
      for(let i=0;i<rows.length;i++){
        const [s,p]=pagePairs[i],groups=history.get(Number(s[0]))||[];
        const variants=historyVariants(d,groups,Number(p[0]),Math.round(Number(rows[i].price||0)*100));
        rows[i].discount_started_at=discountStartAt(historyEvents(d,variants),rows[i].current_price,rows[i].crawled_time);
      }
    }catch(error){
      console.warn("Unable to establish discount start dates",error);
      // Missing history is not a reason to fabricate a date or fail the list.
    }
  }
  return {rows,total:found.length,hasNext:page*size<found.length};
}
function storeView(d,s,location){
  return {store_id:Number(s[0]),store_uuid:d.ids.get(Number(s[0])),
    store_name:s[1],name:s[1],city:s[2],locality:s[3],
    rating_value:s[6],rating:s[6],review_count:Number(s[7]||0),
    total_menu_items:s[14]??s[11].length,latitude:s[4],longitude:s[5],
    street_address:s[12],address:s[12],order_action_url:s[13],
    first_seen:s[9],last_seen:s[10],
    distance_km:location?.enabled?distance(Number(location.latitude),Number(location.longitude),
      Number(s[4]),Number(s[5])):null};
}
function compareStores(a,b,sort){
  const dir=sort.endsWith("_asc")?1:-1;
  if(sort==="reviews_desc"||sort==="reviews_asc")return dir*(money(a[7])-money(b[7]));
  if(sort==="items_desc"||sort==="items_asc")return dir*((a[14]??a[11].length)-(b[14]??b[11].length));
  if(sort==="name_asc"||sort==="store_name_asc"||sort==="store_name_desc")return dir*nameCollator.compare(String(a[1]||""),String(b[1]||""));
  if(sort==="new_desc"||sort==="new_asc")return compareKnown(observedTime(a[9]),observedTime(b[9]),dir);
  return dir*(money(a[6])-money(b[6]))||money(b[7])-money(a[7]);
}
export async function searchStoresPage({page=1,pageSize=50,keyword="",city="",newOnly=true,sort="rating_desc",location=null}={}){
  const d=await load(),words=String(keyword).trim().split(/\s+/).filter(Boolean);
  const found=d.shops.filter(s=>s[8]&&s[1]&&nearby(s,location)&&
    (!newOnly||newStore(s,d.cutoff,d.latest))&&
    (!city||city==="全部"||String(s[2]||"").includes(city))&&
    words.every(w=>norm([s[1],s[3],s[12]].join(" ")).includes(norm(w))));
  found.sort((a,b)=>compareStores(a,b,sort)||Number(a[0])-Number(b[0]));
  const p=Math.max(1,Math.floor(Number(page)||1)),n=Math.max(1,Math.min(50,Number(pageSize)||50));
  return {rows:found.slice((p-1)*n,p*n).map(s=>storeView(d,s,location)),
    total:found.length,hasNext:p*n<found.length};
}
export async function metadata(){return (await load()).meta;}
export async function fastSummary(){return (await load()).summary;}
export async function hasWebIndex(){await load();return true;}
export async function refreshCatalog(){state=null;loading=null;return load();}
export async function searchStores({keyword="",location=null,newOnly=false,limit=50000}={}){
  const out=[];for(let page=1;page<=30&&out.length<limit;page++){
    const r=await searchStoresPage({keyword,location,newOnly,page});
    out.push(...r.rows);if(!r.hasNext)break;
  }
  return out.slice(0,Math.min(limit,1500));
}
export async function directory(location=null,limit=50000){return searchStores({location,limit});}
export async function getStoresInLocation(location){
  const stores=await searchStores({location});
  return {key:JSON.stringify(location||{}),storeIds:new Set(stores.map(s=>s.store_id)),stores};
}
export async function searchPacked({keyword="",city="",promo=false,newOnly=false,minDiscount=null,minArchiveDiscount=null,location=null,limit=50000}={}){
  const rows=[],n=Math.min(Math.max(Number(limit)||50,0),1500);
  for(let page=1;rows.length<n;page++){
    const r=await searchProductsPage({kind:promo?"promos":newOnly?"newProducts":"global",
      keyword,city,location,page,minDiscount:minDiscount||0});
    rows.push(...r.rows);if(!r.hasNext)break;
  }
  return rows.filter(p=>minArchiveDiscount==null||money(p.archive_discount_pct)>=Number(minArchiveDiscount)).slice(0,n);
}
export async function loadPackedDashboard(){throw Error("Unbounded dashboard reads are disabled");}
export async function packedCurrentProduct(storeUuid,productUuid){
  const d=await load(),s=d.byUuid.get(String(storeUuid));
  if(!s)return null;
  const {products,store}=await readShop(s);
  const index=products.findIndex(p=>String(p.product_uuid)===String(productUuid));
  if(index<0)return null;
  const p=s[11].find(p=>Number(p[0])===index);
  return p?productCard(s,p,products[index],store,d,null):null;
}
function expandHistoryVariant(fEnc){
  if(typeof fEnc==="number")return [fEnc,0,1,0,1,fEnc,fEnc];
  if(fEnc[0]===1){const [,m,b,f]=fEnc;return [m,1,b,f,b+f,m*(b+f),m*b];}
  return fEnc.slice(1);
}
function decodeHistoryShopV3(rec,ordinal,curPriceCents){
  const [masks,ordsCol,nvarsCol,midsCol,menusCol,exMCol,exPCol,exBuyCol,exFreeCol,exRaw]=rec;
  const itemCount=ordsCol[0]===1?1:(ordsCol[0]===5?ordsCol[1].byteLength:ordsCol[1].length);
  const ords=colDecode(ordsCol,itemCount);
  const itemPos=ords.indexOf(ordinal);
  if(itemPos<0)return [];
  const nvars=colDecode(nvarsCol,itemCount);
  let varOffset=0;
  for(let i=0;i<itemPos;i++)varOffset+=nvars[i];
  const totalVars=nvars.reduce((a,b)=>a+b,0);
  const mids=colDecode(midsCol,totalVars);
  const menus=colDecode(menusCol,totalVars);
  let c1=0,c2=0;
  for(let i=0;i<totalVars;i++){if(menus[i]===-1)c1++;else if(menus[i]===-2)c2++;}
  const exM=colDecode(exMCol,c1+c2);
  const exP=colDecode(exPCol,c2);
  const exBuy=colDecode(exBuyCol,c1);
  const exFree=colDecode(exFreeCol,c1);
  let iM=0,iP=0,iBF=0,iRaw=0;
  for(let i=0;i<varOffset;i++){
    const m=menus[i];
    if(m===-1){iM++;iBF++;}
    else if(m===-2){iM++;iP++;}
    else if(m===-3){iRaw++;}
  }
  const k=nvars[itemPos],out=new Array(k);
  for(let j=0;j<k;j++){
    const vi=varOffset+j,m=menus[vi],mask=masks[mids[vi]];
    let fields;
    if(m===-1){
      const menu=exM[iM]===null?curPriceCents:decompactCents(exM[iM]);iM++;
      const buy=exBuy[iBF],free=exFree[iBF];iBF++;
      fields=[menu,1,buy,free,buy+free,menu*(buy+free),menu*buy];
    }else if(m===-2){
      const menu=exM[iM]===null?curPriceCents:decompactCents(exM[iM]);iM++;
      const pay=decompactCents(exP[iP++]);
      fields=[menu,2,1,0,1,menu,pay];
    }else if(m===-3){
      fields=exRaw[iRaw++];
    }else{
      const menu=m===null?curPriceCents:decompactCents(m);
      fields=[menu,0,1,0,1,menu,menu];
    }
    out[j]=[fields,mask];
  }
  return out;
}
async function pageHistoryGroups(d,shops){
  const unique=[...new Map(shops.map(s=>[Number(s[0]),s])).values()];
  const result=new Map();
  if(!unique.length)return result;
  if(d.compactMeta){
    const ids=[...new Set(unique.map(s=>Number(s[17]||0)).filter(id=>id>0))];
    const chunks=new Map(ids.filter(id=>d.histChunkCache.has(id)).map(id=>[id,d.histChunkCache.get(id)]));
    const missing=ids.filter(id=>!chunks.has(id));
    if(missing.length){
      const rows=await d.db.query("SELECT id,payload FROM history_chunks WHERE id IN ("+missing.join(",")+")");
      for(const row of rows){
        const id=Number(row.id),chunk=unpack(row.payload);
        chunks.set(id,chunk);d.histChunkCache.set(id,chunk);
      }
      while(d.histChunkCache.size>16)d.histChunkCache.delete(d.histChunkCache.keys().next().value);
    }
    for(const s of unique)result.set(Number(s[0]),chunks.get(Number(s[17]||0))?.[Number(s[18]||0)]||[]);
  }else{
    const keys=unique.map(s=>queryStoreKey(d.ids.get(Number(s[0]))));
    const rows=await d.db.query("SELECT lower(hex(store)) AS shop_key,payload FROM price_history WHERE store IN ("+keys.join(",")+")");
    const byKey=new Map(rows.map(r=>[String(r.shop_key),unpack(r.payload)]));
    for(const s of unique){
      const id=Number(s[0]),sid=d.ids.get(id);
      result.set(id,byKey.get(sid.replace(/-/g,"").toLowerCase())||[]);
    }
  }
  return result;
}
function historyVariants(d,groups,ordinal,curPriceCents){
  if(d.compactV3)return groups?.length?decodeHistoryShopV3(groups,ordinal,curPriceCents):[];
  const variants=groups.find(g=>Number(g[0])===ordinal)?.[1]||[];
  return d.compactMeta?variants.map(([fEnc,mask])=>[expandHistoryVariant(fEnc),mask]):variants;
}
export async function packedHistory(storeUuid,productUuid){
  const d=await load(),s=d.byUuid.get(String(storeUuid));
  if(!s)return [];
  const {products}=await readShop(s);
  const ordinal=products.findIndex(p=>String(p.product_uuid)===String(productUuid));
  if(ordinal<0)return [];
  const history=await pageHistoryGroups(d,[s]);
  const curPriceCents=Math.round(Number(products[ordinal].price||0)*100);
  return historyEvents(d,historyVariants(d,history.get(Number(s[0]))||[],ordinal,curPriceCents));
}
export function discountStartAt(events,currentPrice,latestAt){
  const target=Number(currentPrice), latest=String(latestAt||"");
  if(!(target>0)||!latest)return null;
  const prices=new Map();
  for(const event of events||[]){
    const at=String(event.event_time||"");
    if(!at||at>latest)continue;
    const state=JSON.parse(event.new_state||"{}");
    if(state.price_evidence_status!=="VERIFIED_MENU"||state.menu_quote_valid!==true)continue;
    const price=Number(state.effective_price);
    if(price>0&&Number.isFinite(price))prices.set(at,price);
  }
  const same=(a,b)=>Math.abs(a-b)<0.005;
  if(prices.has(latest)&&!same(prices.get(latest),target))return null;
  prices.set(latest,target);
  const ordered=[...prices].sort((a,b)=>a[0].localeCompare(b[0]));
  let i=ordered.length-1;
  while(i>0&&same(ordered[i-1][1],target))i--;
  // No preceding higher price means the beginning of this price drop is unproven.
  return i>0&&ordered[i-1][1]>target?ordered[i][0]:null;
}
function historyEvents(d,variants){
  const events=[];
  for(const [fields,mask] of variants){
    const [menu,kind,buy,free,received,,payable]=fields;
    if(!(menu>0&&received>0&&payable>0))continue;
    let bits=0n;
    for(let i=mask.length-1;i>=0;i--)bits=(bits<<8n)|BigInt(mask[i]);
    for(let pos=0;bits>0n;pos++,bits>>=1n){
      if(!(bits&1n))continue;
      const pair=d.observations[pos];
      if(!pair)throw Error("Price mask refers to an unknown batch");
      const state={price:menu/100,quantity:Number(received),
        promo_type:kind===0?"無":kind===1?"買"+buy+"送"+free:"直接折價",
        effective_price:payable/(100*received),
        price_evidence_status:"VERIFIED_MENU",menu_quote_valid:true,
        price_valid:false,delivery_available:false};
      events.push({event_time:pair[1],event_type:"MENU_QUOTE",new_state:JSON.stringify(state)});
    }
  }
  return events.sort((a,b)=>String(a.event_time).localeCompare(String(b.event_time)));
}
export function normalizePriceHistoryEvents(events){return (events||[]).slice().sort(
  (a,b)=>String(a.event_time||"").localeCompare(String(b.event_time||"")));}
export function geoTileKeys(location,cellDegrees=0.025){
  if(!location?.enabled)return [];
  const lat=Number(location.latitude),lon=Number(location.longitude),radius=Number(location.radiusKm);
  if(![lat,lon,radius].every(Number.isFinite))return [];
  const delta=radius/111,keys=[];
  for(let a=Math.floor((lat-delta)/cellDegrees);a<=Math.floor((lat+delta)/cellDegrees);a++)
    for(let b=Math.floor((lon-delta)/cellDegrees);b<=Math.floor((lon+delta)/cellDegrees);b++)
      keys.push(a+":"+b);
  return keys;
}

/** Shared read-only consumer API (EW/FP). No additional product database. */
export async function consumerStores(location=null,keyword=""){
  const d=await load(),words=String(keyword||"").trim().split(/\s+/).filter(Boolean);
  return d.shops.filter(s=>s[8]&&s[1]&&nearby(s,location)&&words.every(w=>norm([s[1],s[3],s[12]].join(" ")).includes(norm(w)))).map(s=>storeView(d,s,location));
}
export async function consumerMenu(storeUuid){
  const d=await load(),s=d.byUuid.get(String(storeUuid));
  if(!s||!s[8])return [];
  const {products,store}=await readShop(s);
  return s[11].filter(p=>p[4]&1).map(p=>{
    const product=products[Number(p[0])];
    if(!product)throw Error("Missing canonical product ordinal");
    return productCard(s,p,product,store,d,null);
  });
}
export async function consumerPriceIndex(location=null){
  const d=await load(),result=[];
  for(const s of d.shops){
    if(!s[8]||!nearby(s,location))continue;
    let minPrice=Infinity,dropCount=0,productCount=0;
    if(d.compactMeta){
      for(const p of s[11]){
        if(!(p[4]&1))continue;
        const price=Number(p[12])/100;
        if(Number.isFinite(price)&&price>0){minPrice=Math.min(minPrice,price);productCount++;}
        if(p[4]&2)dropCount++;
      }
    }else{
      const {products,store}=await readShop(s);
      for(const p of s[11]){
        if(!(p[4]&1))continue;
        const product=products[Number(p[0])];
        if(!product)throw Error("Missing canonical product ordinal");
        const card=productCard(s,p,product,store,d,null);
        const price=Number(card.eff_price);
        if(Number.isFinite(price)&&price>0){minPrice=Math.min(minPrice,price);productCount++;}
        if(card.is_price_drop)dropCount++;
      }
    }
    if(productCount||dropCount)result.push([d.ids.get(Number(s[0])),{minPrice,dropCount,productCount}]);
  }
  return result;
}


/* FR's local dataset uses the same geographic filter for cards and rows. */
export async function frScopedOverview(location){
  const d=await load();
  if(!location?.enabled)return {meta:d.meta,summary:d.summary};
  const c={stores:0,products:0,current:0,ref:0,promos:0,newStores:0,newProducts:0,deals:0,maxSavings:0};
  for(const s of d.shops){
    if(!s[8]||s[4]==null||s[5]==null||s[4]===""||s[5]===""||!nearby(s,location))continue;
    c.stores++;if(newStore(s,d.cutoff,d.latest))c.newStores++;
    for(const p of s[11]){
      if(!(p[4]&1))continue;
      c.products++;if(p[4]&8)c.current++;if(p[4]&2)c.deals++;
      c.maxSavings=Math.max(c.maxSavings,money(p[6]));
      if(p[10])c.promos++;if(p[5]>0)c.ref++;
      if(oldStoreNewProduct(s,p,d.cutoff,d.latestTime,d.productFirstSeen))c.newProducts++;
    }
  }
  return {meta:{...d.meta,source_counts:{stores:c.stores,products:c.products},published_searchable_products:c.products,published_searchable_stores:c.stores,active_products:c.products,current_verified_products:c.current,active_comparable_products:c.ref,seven_day_reference_products:c.ref,active_platform_promotions:c.promos},summary:{stores:c.newStores,newProducts:c.newProducts,promotions:c.promos,maxSavings:c.maxSavings,deals:c.deals}};
}

// Shared codecs and comparison rules for the opt-in FRT V10 reader.
// No change to the V9 public API or loading path.
export const v10Primitives = {unpack,unpackStringDict,numDec,distance,uuid,uuidBase64Url,shortUrlDec,colDecode,leb128Decode,observedTime,compareProducts,compareStores,storeView,productCard,warmShops,historyEvents,historyVariants,pageHistoryGroups,norm,money,sortPrice};
