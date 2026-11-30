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
    },null,{timeout:80000});
    const loadMs=Date.now()-startupAt;
    const home=await page.evaluate(()=>({
      batch:document.getElementById('batch-time-text')?.textContent?.trim()||'',
      stat:document.getElementById('stat-big-discounts')?.textContent?.trim()||'',
      grid:document.getElementById('discounts-grid')?.textContent?.trim().slice(0,250)||'',
      error:window.__FR_LAST_LOAD_ERROR__||null
    }));
    if(home.error||/資料庫載入失敗|失敗|逾時/.test(home.batch)||
       /資料暫時無法載入|重新載入資料/.test(home.grid)||
       loadMs>75000)throw Error("Homepage load unacceptable: "+JSON.stringify({home,loadMs}));
    console.log("FR_REAL_HOMEPAGE_READY="+JSON.stringify({home,loadMs}));
    const result=await page.evaluate(async()=>{
      const selected=window.UBER_RADAR_CONFIG?.ENABLE_SQLITE?"./sqlite-catalog.js":"./static-catalog.js";
      if(!window.UBER_RADAR_CONFIG?.ENABLE_SQLITE)throw Error("Website did not switch to SQL adapter");
      const client=await import(selected+"?_t="+(window.__APP_LOAD_TIME__||"v2"));
      const meta=await client.metadata();
      const stores=await client.searchStoresPage({newOnly:false,page:1});
      const keyword=await client.searchProductsPage({kind:"global",keyword:"雞排",page:1});
      const discounts=await client.searchProductsPage({kind:"discounts",page:1});
      const promotions=await client.searchProductsPage({kind:"promos",page:1});
      const info=window.__FR_SQLITE_RELEASE__||null;
      let current=null,history=null;
      if(keyword.rows.length){
        const r=keyword.rows[0];
        current=await client.packedCurrentProduct(r.store_uuid,r.product_uuid);
        history=await client.packedHistory(r.store_uuid,r.product_uuid);
      }
      return {meta,stores:stores.rows.length,keywords:keyword.rows.length,
        discounts:discounts.rows.length,promotions:promotions.rows.length,
        current:Boolean(current),history:Array.isArray(history),info};
    });
    console.log("FR_SQLITE_FULL_SITE_CONTRACT="+JSON.stringify(result));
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
