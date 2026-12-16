/** V10 candidate read engine. Runs in the browser's data-processing Worker.
 * Uses one SQLite connection through the injected RPC query function.
 * The UI receives only summaries and the selected page, never catalog buffers.
 */
import {v10Primitives as P} from "./sqlite-catalog.js";
const FORMAT="foodradar-relational-overlay-v10";
const SEGMENT=2048, URL_PREFIX="https://www.ubereats.com/tw/store/";
const token=(arr,id)=>id>=0?arr[id]??null:null;
const safeId=id=>{if(!Number.isSafeInteger(id)||id<1)throw Error("Invalid store ID");return id;};
const sqlKey=key=>{if(typeof key!=="string"||!/^[A-Za-z0-9_:]+$/.test(key))throw Error("Invalid block key");return "'"+key+"'";};
const intersects=(ids,scope)=>ids.some(id=>scope.has(id));
const chunks=(values,n)=>Array.from({length:Math.ceil(values.length/n)},(_,i)=>values.slice(i*n,(i+1)*n));
const amount=P.money;
const roundPage=(v)=>Math.max(1,Math.floor(Number(v)||1));
const pageSize=v=>Math.min(50,roundPage(v??50));
const coords=(a,b)=>a!=null&&b!=null&&a!==""&&b!==""&&Number.isFinite(Number(a))&&Number.isFinite(Number(b));
const isDrop=o=>o.kind==="discounts"||o.promoType==="實質降價30";

export function resolveScope(geos, points, observedByPoint, location){
  const a=Number(location?.latitude), b=Number(location?.longitude), r=Number(location?.radiusKm);
  if(!location?.enabled||!coords(location.latitude,location.longitude)||!Number.isFinite(r)||r<0.1||r>5||Math.abs(a)>90||Math.abs(b)>180)
    throw Error("Valid existing 0.1–5 km search radius is required");
  const nearby=new Set(), observed=new Set(), wanted=[];
  for(const g of geos.values()){
    if(g[3]&&coords(g[1],g[2])&&P.distance(a,b,Number(g[1]),Number(g[2]))<=r)nearby.add(g[0]);
  }
  for(const point of points){
    if(P.distance(a,b,point[1],point[2])<=r){
      wanted.push(point);
      for(const id of observedByPoint.get(point[0])||[]){
        if(geos.get(id)?.[3]&&!nearby.has(id))observed.add(id);
      }
    }
  }
  return {nearby,observed,ids:new Set([...nearby,...observed]),wanted};
}

export function decodeV10Block(raw){
  const [v,n,cols]=raw;
  if(v!==10||!Number.isSafeInteger(n)||n<=0||n>16384||cols.length!==13)throw Error("Invalid V10 product block");
  const out=cols.map((c,i)=>{
    const values=P.colDecode(c,n);
    if(values.length!==n)throw Error("V10 column length mismatch");
    if([0,1,2,3,4,8,9].includes(i))return Int32Array.from(values);
    if(i===5)return Uint8Array.from(values);
    if([6,7,10].includes(i))return Float64Array.from(values,v=>P.numDec(v)||0);
    return values;
  });
  return {n,cols:out};
}

export function createV10Catalog(db){
  if(db.meta.format!==FORMAT)throw Error("Not a V10 serving SQLite");
  let opened,pricesPromise,scopePromise,scopeKey;
  const geos=new Map(), storeHeaders=new Map(), storeRows=new Map();
  const blockCache=new Map(),loadedDict=new Set(), ids=new Map();
  let manifest,delivery,sourceMeta,latest,latestTime;
  const d={db,d:{product_name:[],category:[]},ids,prices:new Map(),compactV3:true,compactMeta:null,
    cjkPair:null,productFirstSeen:new Map(),cache:new Map(),chunkCache:new Map(),histChunkCache:new Map(),
    uuidChunkCache:new Map(),sharedDescs:null,sharedDescsPromise:null};
  const stores=new Map();

  async function getRows(table,keys){
    if(!keys.length)return [];
    if(!["dictionary","relational_frontend_index"].includes(table))throw Error("Invalid V10 table");
    const result=[];
    for(const batch of chunks([...new Set(keys)],64)){
      const rows=await db.query("SELECT key,payload FROM "+table+" WHERE key IN ("+batch.map(sqlKey).join(",")+")");
      if(rows.length!==batch.length)throw Error("Missing V10 block");
      result.push(...rows);
    }
    return result;
  }
  async function readIndex(keys){
    const missing=keys.filter(key=>!blockCache.has(key));
    for(const row of await getRows("relational_frontend_index",missing)){
      const raw=P.unpack(row.payload);
      blockCache.set(row.key,row.key.startsWith("products:")?decodeV10Block(raw):raw);
    }
    const values=keys.map(k=>{if(!blockCache.has(k))throw Error("Missing V10 block "+k);return blockCache.get(k);});
    while(blockCache.size>48)blockCache.delete(blockCache.keys().next().value);
    return values;
  }
  async function open(){
    if(!opened)opened=(async()=>{
      const [geo,mf,dp]=await readIndex(["geo_stores","geo_manifest","delivery_points"]);
      manifest=mf;delivery=dp;
      if(delivery.source.batch_id!==db.meta.batch)throw Error("Delivery batch mismatch");
      for(const g of geo){
        safeId(g[0]);
        if(geos.has(g[0]))throw Error("Duplicate geo store");
        geos.set(g[0],g);
        // Rating is part of the compact geo record so default numeric sorts
        // retain the exact V9 tie-break without reading every store's text.
        stores.set(g[0],[g[0],null,null,null,g[1],g[2],g[12],null,g[3],null,null,[],null,null,0,0,0,0,0]);
      }
      if(geos.size!==db.meta.counts.stores)throw Error("Geo inventory mismatch");
      const dict=Object.fromEntries((await getRows("dictionary",["__cjk","__tokens","__crawl_batches","__batch_keys","__metadata"])).map(r=>[r.key,P.unpack(r.payload)]));
      d.cjkPair=dict.__cjk;d.compactMeta=dict.__tokens;d.observations=dict.__batch_keys;
      const times=dict.__crawl_batches.map(r=>String(r[1]||"")).filter(Boolean);
      if(!times.length)throw Error("No verified source batch times");
      latest=times.reduce((a,b)=>a>b?a:b);latestTime=P.observedTime(latest);
      if(!Number.isFinite(latestTime))throw Error("Invalid latest time");
      d.latest=latest;d.latestTime=latestTime;d.cutoff=latestTime-7*86400000;
      sourceMeta={...Object.fromEntries(dict.__metadata),application:"FoodRadar",latest_batch:db.meta.batch,
        latest_processed_at:latest,baseline_processed_at:times.reduce((a,b)=>a<b?a:b),
        seven_day_verified_dates:[...new Set(times.map(t=>t.slice(0,10)))].sort(),seven_day_history_incomplete:false};
    })().catch(e=>{opened=null;throw e;});
    return opened;
  }
  async function scope(location){
    await open();
    const key=JSON.stringify([location?.enabled,location?.latitude,location?.longitude,location?.radiusKm]);
    if(scopePromise&&key===scopeKey)return scopePromise;
    scopeKey=key;
    scopePromise=(async()=>{
      const initial=resolveScope(geos,delivery.points,new Map(),location);
      const wanted=new Set(initial.wanted.map(p=>p[0]));
      const keys=[...new Set(initial.wanted.map(p=>p[3]))];
      const memberships=new Map();
      for(const block of await readIndex(keys)){
        for(const [id,n,raw] of block){
          if(!wanted.has(id))continue;
          const delta=P.leb128Decode(new Uint8Array(raw),n);
          let previous=0;
          memberships.set(id,delta.map(v=>previous+=v));
        }
      }
      if(memberships.size!==wanted.size)throw Error("Missing delivery observation block");
      return resolveScope(geos,delivery.points,memberships,location);
    })().catch(e=>{if(scopeKey===key)scopePromise=null;throw e;});
    return scopePromise;
  }
  async function prices(){
    if(!pricesPromise)pricesPromise=db.query("SELECT id,original_cents,effective_cents,quantity,promotion FROM relational_prices")
      .then(rows=>{for(const r of rows)d.prices.set(Number(r.id),r);}).catch(e=>{pricesPromise=null;throw e;});
    await pricesPromise;
  }
  async function textDictionary(kind, values){
    const wanted=[...new Set(values.filter(x=>Number.isSafeInteger(x)&&x>=0).map(id=>Math.floor(id/SEGMENT)))];
    const keys=wanted.map(seg=>kind+":"+String(seg).padStart(6,"0")).filter(k=>!loadedDict.has(k));
    for(const row of await getRows("dictionary",keys)){
      const start=Number(row.key.split(":")[1])*SEGMENT;
      const text=P.unpackStringDict(P.unpack(row.payload),d.cjkPair);
      for(let i=0;i<text.length;i++)d.d[kind][start+i]=text[i];
      loadedDict.add(row.key);
    }
  }
  async function names(pairs){
    await textDictionary("product_name",pairs.map(x=>x[1][1]));
    await textDictionary("category",pairs.map(x=>x[1][2]));
  }
  async function storeDetails(wanted){
    const target=new Set(wanted);
    const missing=[...target].filter(id=>!storeRows.has(id)).map(safeId);
    for(const batch of chunks(missing,500)){
      const rows=await db.query("SELECT id,uuid,name,city,locality,lat,lon,rating,review_count,active FROM relational_stores WHERE id IN ("+batch.join(",")+")");
      if(rows.length!==batch.length)throw Error("Missing V10 store master row");
      for(const row of rows){storeRows.set(Number(row.id),row);ids.set(Number(row.id),P.uuid(row.uuid));}
    }
    const needHeaders=new Set([...target].filter(id=>!storeHeaders.has(id)));
    for(const rows of await readIndex(manifest.headers.filter(r=>intersects(r[1],needHeaders)).map(r=>r[0]))){
      for(const header of rows)storeHeaders.set(header[0],header);
    }
    for(const id of target){
      const st=storeRows.get(id),h=storeHeaders.get(id),s=stores.get(id);
      if(!st||!h||!s)throw Error("Missing V10 store header");
      const rem=h[5],url=Array.isArray(rem)?P.shortUrlDec(rem[0]):URL_PREFIX+encodeURIComponent(rem===null?(st.name||""):rem)+"/"+P.uuidBase64Url(st.uuid);
      Object.assign(s,{1:st.name,2:st.city,3:st.locality,6:st.rating,7:st.review_count,
        9:token(d.compactMeta.ts,h[1]),10:token(d.compactMeta.ts,h[2]),
        12:h[4],13:url,14:h[3],15:h[6],16:h[7],17:h[8],18:h[9]});
    }
  }
  function product(block,i){
    const c=block.cols,f=c[5][i],pid=c[4][i],pr=d.prices.get(pid);
    if(!pr)throw Error("Missing normalized price ID");
    const p=[c[1][i],c[2][i],c[3][i],pid,f&15,c[6][i],c[7][i],token(d.compactMeta.ts,c[8][i])||"",
      (f>>4)&1,(f>>5)&1,(f>>6)&1,pr.promotion||"",
      (f&128)&&pr.effective_cents>0?Number(pr.effective_cents):null,c[10][i]];
    return [stores.get(c[0][i]),p,c[11][i],c[12][i],token(d.compactMeta.ts,c[9][i])];
  }
  function blockKeys(wanted,opts){
    let mask=0;
    if(isDrop(opts))mask=1;
    else if(opts.kind==="newProducts")mask=4;
    else if(opts.kind==="promos"||(opts.kind==="global"&&opts.sort==="promo_only"))mask=2;
    return manifest.products.filter(row=>(!mask||row[2]&mask)&&intersects(row[1],wanted)).map(row=>row[0]);
  }
  async function pairsFor(wanted,opts={}){
    await prices();
    const out=[];
    // Fetch bounded batches rather than retaining every decompressed block.
    for(const keys of chunks(blockKeys(wanted,opts),8)){
      for(const block of await readIndex(keys)){
        const c=block.cols;
        for(let i=0;i<block.n;i++){
          if(!wanted.has(c[0][i]))continue;
          const flags=c[5][i];
          if(isDrop(opts)&&!(flags&2))continue;
          if(!isDrop(opts)&&opts.kind==="newProducts"&&!(flags&16))continue;
          if(!isDrop(opts)&&(opts.kind==="promos"||(opts.kind==="global"&&opts.sort==="promo_only"))&&!(flags&64))continue;
          out.push(product(block,i));
        }
      }
    }
    return out;
  }
  function matches(pair,opts){
    const [s,p]=pair;
    if(!s[8]||!(p[4]&1))return false;
    if(opts.city&&opts.city!=="全部"&&!String(s[2]||"").includes(opts.city))return false;
    const category=d.d.category[p[2]]||"";
    if(opts.category&&opts.category!=="全部"&&!category.includes(opts.category))return false;
    const words=String(opts.keyword||"").trim().split(/\s+/).filter(Boolean);
    if(words.length&&!words.every(w=>P.norm([d.d.product_name[p[1]],category,s[1],s[3],s[12]].join(" ")).includes(P.norm(w))))return false;
    if(isDrop(opts)){
      if(!(p[4]&2)||amount(p[5])<amount(opts.minDiscount||30)||amount(p[6])<amount(opts.minSavings||0))return false;
    }else if(opts.kind==="newProducts"){
      if(!p[8])return false;
    }else if(opts.kind==="promos"){
      if(!p[10])return false;
      if(opts.promoType==="平台優惠"&&!p[9])return false;
      if(opts.promoType==="買一送一"&&(!p[9]||!/^買[0-9]+送[0-9]+$/.test(String(p[11]||""))))return false;
      if(opts.promoType==="折"&&(!p[9]||p[11]!=="直接折價"))return false;
      if(["半價","加1元","多入"].includes(opts.promoType))return false;
    }else if(opts.kind==="global"&&opts.sort==="promo_only"&&!p[10])return false;
    if(["newProducts","global"].includes(opts.kind)&&/^(0-100|100-200|200-500|500-)$/.test(opts.priceRange||"")){
      const [lo,hi]=opts.priceRange.split("-");
      const v=p[12];
      if(!Number.isFinite(v)||v<=0||v<Number(lo)*100||v>=(hi===""?Infinity:Number(hi)*100))return false;
    }
    return true;
  }
  async function fullShops(wanted){
    const unique=[...new Set(wanted)],missing=unique.filter(id=>!d.cache.has(id));
    if(!missing.length)return;
    await storeDetails(missing);
    const rows=await pairsFor(new Set(missing)),byId=new Map(missing.map(id=>[id,[]]));
    await names(rows);
    for(const [s,p] of rows)byId.get(s[0]).push(p);
    for(const id of missing){
      const s=stores.get(id),arr=byId.get(id).sort((a,b)=>a[0]-b[0]);
      if(arr.length!==storeHeaders.get(id)[10]||arr.some((p,i)=>p[0]!==i))throw Error("V10 canonical ordinal missing");
      s[11]=arr;
    }
    // Do not exceed the existing shared shop-chunk cache while warming a page.
    for(const batch of chunks(missing,12))await P.warmShops(d,batch.map(id=>[stores.get(id),null]));
  }
  function evidence(row,s,sc,location){
    const a=s[4],b=s[5];
    row.distance_km=coords(a,b)&&location?.enabled?P.distance(Number(location.latitude),Number(location.longitude),Number(a),Number(b)):null;
    row.delivery_observed_outside_radius=Boolean(sc?.observed.has(s[0]));
    row.delivery_observation_batch=row.delivery_observed_outside_radius?delivery.source.batch_id:null;
    return row;
  }
  function dealCard(pair,sc,location){
    const [s,p,date,card,first]=pair;
    if(!card)throw Error("Missing V10 historical-deal projection");
    const id=P.uuid(card[0]);
    return evidence({product_id:id,product_uuid:id,store_id:ids.get(s[0]),store_uuid:ids.get(s[0]),
      store_name:s[1],product_name:d.d.product_name[p[1]],category_name:d.d.category[p[2]],
      city:s[2],locality:s[3],street_address:s[12],latitude:s[4],longitude:s[5],
      original_price:P.numDec(card[1]),current_price:P.numDec(card[2]),price:P.numDec(card[3]),
      order_action_url:card[4]||s[13],crawled_time:card[5]||latest,quantity:Number(card[6]||1),
      first_seen:first,discount_pct:p[5],savings_amount:p[6],discount_started_at:date},s,sc,location);
  }
  async function overview(location){
    const sc=await scope(location);
    const count={stores:0,products:0,current:0,ref:0,promos:0,newStores:0,newProducts:0,deals:0,maxSavings:0};
    for(const id of sc.ids){
      const g=geos.get(id);
      count.stores++;
      count.products+=g[4];count.current+=g[5];count.ref+=g[6];count.promos+=g[7];
      count.newStores+=g[8];count.newProducts+=g[9];count.deals+=g[10];count.maxSavings=Math.max(count.maxSavings,g[11]);
    }
    return {meta:{...sourceMeta,source_counts:{stores:count.stores,products:count.products},
      published_searchable_products:count.products,published_searchable_stores:count.stores,active_products:count.products,
      current_verified_products:count.current,active_comparable_products:count.ref,seven_day_reference_products:count.ref,
      active_platform_promotions:count.promos,remote_observed_stores:sc.observed.size,delivery_observation_batch:delivery.source.batch_id},
      summary:{stores:count.newStores,newProducts:count.newProducts,promotions:count.promos,maxSavings:count.maxSavings,deals:count.deals}};
  }
  async function searchProductsPage(opts={}){
    const sc=await scope(opts.location),page=roundPage(opts.page),size=pageSize(opts.pageSize);
    let pairs=await pairsFor(sc.ids,opts);
    const text=Boolean(String(opts.keyword||"").trim()),category=opts.category&&opts.category!=="全部",
      sort=String(opts.sort||""), nameSort=/^(name|product_name)_/.test(sort);
    if(text||nameSort)await names(pairs);
    else if(category)await textDictionary("category",pairs.map(x=>x[1][2]));
    if(text||/^store_name_/.test(sort)||(opts.city&&opts.city!=="全部"))await storeDetails([...new Set(pairs.map(x=>x[0][0]))]);
    pairs=pairs.filter(row=>matches(row,opts));
    const sortKind=isDrop(opts)?"discounts":opts.kind;
    d.productFirstSeen=new Map();
    if(sortKind==="newProducts"){
      for(const [,p,,,first] of pairs)d.productFirstSeen.set(p,P.observedTime(first));
    }
    pairs.sort((a,b)=>P.compareProducts(d,a,b,opts.sort,sortKind));
    const total=pairs.length,selected=pairs.slice((page-1)*size,page*size);
    await names(selected);
    const pageStores=selected.map(x=>x[0][0]);
    await storeDetails(pageStores);
    let rows;
    if(opts.kind==="discounts")rows=selected.map(p=>dealCard(p,sc,opts.location));
    else{
      await fullShops(pageStores);
      rows=await Promise.all(selected.map(async ([s,p,date])=>{
        const shop=await d.cache.get(s[0]),item=shop?.products[p[0]];
        if(!item)throw Error("Missing V10 detail ordinal");
        const card=P.productCard(s,p,item,shop.store,d,opts.location);
        if(opts.kind==="newProducts")card.listing_started_at=card.first_seen;
        if(sortKind==="discounts")card.discount_started_at=date;
        return evidence(card,s,sc,opts.location);
      }));
    }
    d.productFirstSeen.clear();
    return {rows,total,hasNext:page*size<total};
  }
  async function searchStoresPage(opts={}){
    const sc=await scope(opts.location),page=roundPage(opts.page),size=pageSize(opts.pageSize);
    const wanted=[...sc.ids].filter(id=>opts.newOnly===false||geos.get(id)[8]);
    await storeDetails(wanted);
    const words=String(opts.keyword||"").trim().split(/\s+/).filter(Boolean);
    const rows=wanted.map(id=>stores.get(id)).filter(s=>s[1]&&
      (!opts.city||opts.city==="全部"||String(s[2]||"").includes(opts.city))&&
      words.every(w=>P.norm([s[1],s[3],s[12]].join(" ")).includes(P.norm(w))));
    rows.sort((a,b)=>P.compareStores(a,b,opts.sort||"rating_desc")||a[0]-b[0]);
    return {rows:rows.slice((page-1)*size,page*size).map(s=>evidence(P.storeView(d,s,opts.location),s,sc,opts.location)),
      total:rows.length,hasNext:page*size<rows.length};
  }
  async function findProduct(storeUuid,productUuid){
    await open();
    const hex=String(storeUuid).replace(/-/g,"");
    if(!/^[0-9a-f]{32}$/i.test(hex))return null;
    const row=(await db.query("SELECT id FROM relational_stores WHERE uuid=X'"+hex+"'"))[0];
    if(!row)return null;
    const id=Number(row.id);
    await fullShops([id]);
    const s=stores.get(id),shop=await d.cache.get(id);
    const ord=shop.products.findIndex(p=>String(p.product_uuid)===String(productUuid));
    return ord<0?null:{s,shop,ord};
  }
  async function packedCurrentProduct(storeUuid,productUuid){
    const item=await findProduct(storeUuid,productUuid);
    return item?P.productCard(item.s,item.s[11][item.ord],item.shop.products[item.ord],item.shop.store,d,null):null;
  }
  async function packedHistory(storeUuid,productUuid){
    const item=await findProduct(storeUuid,productUuid);
    if(!item)return [];
    const {s,shop,ord}=item,groups=await P.pageHistoryGroups(d,[s]);
    return P.historyEvents(d,P.historyVariants(d,groups.get(s[0])||[],ord,Math.round(Number(shop.products[ord].price||0)*100)));
  }
  return {open,overview,metadata:async loc=>(await overview(loc)).meta,
    fastSummary:async loc=>(await overview(loc)).summary,
    searchProductsPage,searchStoresPage,packedCurrentProduct,packedHistory,
    discountCount:async opts=>(await searchProductsPage({...opts,kind:"discounts",page:1,pageSize:1})).total};
}
