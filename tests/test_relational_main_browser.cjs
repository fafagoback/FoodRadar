/** Full legacy homepage query contract, backed ONLY by public HF SQLite. */
const {chromium}=require("playwright");
(async()=>{
  const browser=await chromium.launch({headless:true,args:["--no-sandbox"]});
  const page=await browser.newPage({viewport:{width:1280,height:800}});
  const errors=[],oldRequests=[];
  page.on("pageerror",err=>errors.push(String(err)));
  page.on("request",request=>{
    if(/\/data\/(manifest\.json|blobs\/)/.test(request.url()))oldRequests.push(request.url());
  });
  try{
    const root=(process.env.FR_TEST_BASE||"http://127.0.0.1:8765/").replace(/\/?$/,"/");
    const startupAt=Date.now();
    await page.goto(root+"index.html",{waitUntil:"domcontentloaded",timeout:30000});
    // Test what actual visitors see, NOT only the standalone data API.
    await page.waitForFunction(()=>{
      const batch=document.getElementById('batch-time-text')?.textContent?.trim()||'';
      const stat=document.getElementById('stat-big-discounts')?.textContent?.trim()||'';
      const grid=document.getElementById('discounts-grid')?.textContent?.trim()||'';
      return batch && !/載入中|正在讀取|正在載入/.test(batch) &&
        stat && !/載入中|待同步/.test(stat) && grid.length>0;
    },null,{timeout:180000});
    const loadMs=Date.now()-startupAt;
    const home=await page.evaluate(()=>({
      batch:document.getElementById('batch-time-text')?.textContent?.trim()||'',
      stat:document.getElementById('stat-big-discounts')?.textContent?.trim()||'',
      grid:document.getElementById('discounts-grid')?.textContent?.trim().slice(0,250)||'',
      error:window.__FR_LAST_LOAD_ERROR__||null
    }));
    if(home.error||/資料庫載入失敗|失敗|逾時/.test(home.batch)||
       /資料暫時無法載入|重新載入資料/.test(home.grid))throw Error("Homepage load failed: "+JSON.stringify({home,loadMs}));
    console.log("FR_REAL_HOMEPAGE_READY="+JSON.stringify({home,loadMs}));
    // Every page must expose field + direction controls; both are wired to a query.
    const controls=await page.evaluate(()=>Array.from(document.querySelectorAll('[data-sort-control]')).map(el=>({
      key:el.dataset.sortControl,fields:Array.from(el.querySelector('select').options).map(o=>o.value),
      direction:el.querySelector('button').dataset.direction
    })));
    if(controls.length!==5||controls.filter(x=>x.key!=='store').some(x=>!['price','discount','store_name','product_name'].every(k=>x.fields.includes(k))))throw Error("Missing sort controls");
    const result=await page.evaluate(async()=>{
      const selected=window.UBER_RADAR_CONFIG?.ENABLE_SQLITE?"./sqlite-catalog.js":"./static-catalog.js";
      if(!window.UBER_RADAR_CONFIG?.ENABLE_SQLITE)throw Error("Website did not switch to SQL adapter");
      const client=await import(selected+"?_t="+(window.__APP_LOAD_TIME__||"v2"));
      const meta=await client.metadata();
      const stores=await client.searchStoresPage({newOnly:false,page:1});
      const keyword=await client.searchProductsPage({kind:"global",keyword:"雞排",page:1});
      const discounts=await client.searchProductsPage({kind:"discounts",page:1});
      const promotions=await client.searchProductsPage({kind:"promos",page:1});
      const sorts={};
      for(const sort of ["price_asc","price_desc","discount_asc","discount_desc","store_name_asc","store_name_desc","product_name_asc","product_name_desc"]){
        const r=await client.searchProductsPage({kind:"global",keyword:"雞排",sort,page:1,pageSize:10});
        const next=await client.searchProductsPage({kind:"global",keyword:"雞排",sort,page:2,pageSize:10});
        const key=x=>x.store_uuid+"/"+x.product_uuid;
        if(r.total!==next.total||r.rows.some(x=>next.rows.some(y=>key(x)===key(y))))throw Error("Sort pagination overlap: "+sort);
        const dir=sort.endsWith("_asc")?1:-1;
        const collator=new Intl.Collator("zh-TW-u-co-stroke",{numeric:true,sensitivity:"base"});
        const value=row=>sort.startsWith("price_")?Number(row.effective_price||row.eff_price)||null:
          sort.startsWith("discount_")?Math.max(Number(row.discount_pct)||0,
            row.is_current_price_observation&&(/^買[0-9]+送[0-9]+$/.test(row.promo_type||"")||row.promo_type==="直接折價")?Number(row.verified_discount_pct)||0:0):
          sort.startsWith("store_name_")?String(row.store_name||""):String(row.product_name||"");
        const rows=[...r.rows,...next.rows];
        for(let i=1;i<rows.length;i++){
          const a=value(rows[i-1]),b=value(rows[i]);
          const cmp=a==null?(b==null?0:1):b==null?-1:
            dir*(typeof a==="string"?collator.compare(a,b):a-b);
          if(cmp>0)throw Error("Sort order mismatch: "+sort+" "+JSON.stringify({a,b}));
        }
        sorts[sort]=r.rows.length;
      }
      const info=window.__FR_SQLITE_RELEASE__||null;
      let current=null,history=null;
      if(keyword.rows.length){
        const r=keyword.rows[0];
        current=await client.packedCurrentProduct(r.store_uuid,r.product_uuid);
        history=await client.packedHistory(r.store_uuid,r.product_uuid);
      }
      return {meta,stores:stores.rows.length,keywords:keyword.rows.length,
        discounts:discounts.rows.length,promotions:promotions.rows.length,
        current:Boolean(current),history:Array.isArray(history),info,sorts};
    });
    console.log("FR_SQLITE_FULL_SITE_CONTRACT="+JSON.stringify(result));
    const classified=await page.evaluate(async()=>{
      const c=await import('./sqlite-catalog.js?_t='+(window.__APP_LOAD_TIME__||'v2'));
      const m=await c.metadata(),s=await c.fastSummary();
      const cutoff=Date.parse(m.latest_processed_at)-7*86400000;
      const time=v=>Date.parse(/^\d{4}-\d{2}-\d{2}$/.test(String(v))?v+'T00:00:00+08:00':v);
      const shops=await c.searchStoresPage({newOnly:true});
      const dishes=await c.searchProductsPage({kind:'newProducts',page:1});
      if(shops.total!==s.stores||dishes.total!==s.newProducts)throw Error('Summary/list mismatch');
      if(shops.rows.some(r=>!(time(r.first_seen)>cutoff&&time(r.first_seen)<=Date.parse(m.latest_processed_at))))throw Error('Old shop in new shop list');
      if(dishes.rows.some(r=>!(time(r.store_first_seen)<=cutoff&&time(r.listing_started_at)>cutoff&&time(r.listing_started_at)<=Date.parse(m.latest_processed_at))))throw Error('Invalid old store new dish');
      return {shops:shops.total,dishes:dishes.total};
    });
    const scope=page.locator('#store-scope-select');
    if(await scope.inputValue()!=='new')throw Error('Wrong initial new store filter');
    await page.locator('#stat-card-stores').click();
    await page.waitForFunction(n=>document.getElementById('new-stores-counter').textContent.replace(/,/g,'').startsWith(n+' 間'),classified.shops);
    await scope.selectOption('all');
    await page.waitForFunction(()=>document.querySelector('#new-stores-grid .radar-card')?.textContent.includes('目前可查詢'));
    await page.locator('#stat-card-stores').click();
    if(await scope.inputValue()!=='new')throw Error('New store card did not reset all-store filter');
    await page.waitForFunction(n=>document.getElementById('new-stores-counter').textContent.replace(/,/g,'').startsWith(n+' 間'),classified.shops);
    await page.locator('#stat-card-products').click();
    await page.waitForFunction(n=>document.getElementById('new-products-counter').textContent.replace(/,/g,'').startsWith(n+' 道')&&(n===0||document.querySelector('#new-products-grid .radar-card')?.textContent.includes('店家首次發現日期')),classified.dishes);
    console.log('FR_NEW_STORE_DISH_UI_PASS='+JSON.stringify(classified));
    if(!result.info||!result.stores||!result.keywords||!result.current||
       !result.history||result.meta.latest_batch!==result.info.batch)
      throw Error("Single SQLite did not satisfy original page API");
    if(oldRequests.length)throw Error("Website still fetched a third product dataset");
    if(errors.length)throw Error("Uncaught browser errors: "+JSON.stringify(errors.slice(0,4)));
    await page.screenshot({path:"fr-sqlite-full-site.png",fullPage:true});
  }catch(e){
    console.error("FR_SQLITE_MAIN_SITE_FAILED",e.message,JSON.stringify({oldRequests,errors}));
    await page.screenshot({path:"fr-sqlite-full-site-failure.png",fullPage:true}).catch(()=>{});
    process.exitCode=1;
  }finally{await browser.close();}
})().catch(e=>{console.error(e);process.exitCode=1});
