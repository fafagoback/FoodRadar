/** Real, remote GitHub Pages browser regression against the already published #506 data. */
const {chromium}=require("playwright");
const EXPECTED_BATCH=process.env.FR_EXPECT_BATCH||"20261129201029";
const EXPECTED_BYTES=Number(process.env.FR_EXPECT_BYTES||"20944896");
const ROOT="https://fafagoback.github.io/FoodRadar/";
const POINTER="https://huggingface.co/datasets/hub-google/FoodRadar/resolve/main/DB/current.json";
const fail=(message)=>{throw Error(message)};
(async()=>{
  const browser=await chromium.launch({headless:true,args:["--no-sandbox"]});
  const page=await browser.newPage({viewport:{width:1365,height:900},deviceScaleFactor:1});
  const pageErrors=[],hfFailed=[],consoleLog=[];
  page.on("pageerror",e=>pageErrors.push(String(e)));
  page.on("requestfailed",r=>{if(/huggingface\.co|hf\.co|xethub/.test(r.url()))hfFailed.push(r.url()+" "+r.failure()?.errorText)});
  page.on("console",m=>{if(/FR_SQLITE|database unavailable|資料庫載入失敗/i.test(m.text()))consoleLog.push(m.type()+": "+m.text())});
  let result=null;
  try{
    const response=await page.goto(ROOT+"index.html",{waitUntil:"domcontentloaded",timeout:45000});
    if(!response?.ok())fail("GitHub Pages HTTP "+response?.status());
    const resultPromise=page.evaluate(async ({expectedBatch,expectedBytes,pointer})=>{
      const cfg=window.UBER_RADAR_CONFIG;
      if(!cfg?.ENABLE_SQLITE||cfg.HF_SQLITE_POINTER!=="DB/current.json")
        throw Error("Public site is not using production SQLite pointer");
      const response=await fetch(pointer+"?qa="+Date.now(),{cache:"no-store",mode:"cors"});
      if(!response.ok)throw Error("Current HF release pointer HTTP "+response.status);
      const h=await response.json();
      if(h.batch!==expectedBatch)throw Error("Wrong HF current batch "+h.batch);
      if(Number(h.size)!==expectedBytes)throw Error("Wrong HF DB byte count "+h.size);
      const client=await import("./sqlite-catalog.js?fr_live_qa="+Date.now());
      const meta=await client.metadata();
      if(meta.latest_batch!==expectedBatch)throw Error("Web client wrong batch "+meta.latest_batch);
      const release=window.__FR_SQLITE_RELEASE__;
      if(release?.batch!==expectedBatch||release?.bytes!==expectedBytes)
        throw Error("Client points to wrong release: "+JSON.stringify(release));
      if(meta.source_counts?.stores!==2681||meta.source_counts?.products!==281131)
        throw Error("Website store/product totals differ: "+JSON.stringify(meta.source_counts));
      if(meta.published_searchable_products!==81482)
        throw Error("Searchable product count mismatch "+meta.published_searchable_products);
      const stores=await client.searchStoresPage({newOnly:false,page:1});
      const keyword=await client.searchProductsPage({kind:"global",keyword:"雞排",page:1});
      const discounts=await client.searchProductsPage({kind:"discounts",page:1});
      const promotions=await client.searchProductsPage({kind:"promos",page:1});
      if(!stores.rows.length||!keyword.rows.length||!discounts.rows.length||!promotions.rows.length)
        throw Error("Empty browse/search/discount/promotion: "+JSON.stringify([stores.rows.length,keyword.rows.length,discounts.rows.length,promotions.rows.length]));
      const p=keyword.rows[0];
      const current=await client.packedCurrentProduct(p.store_uuid,p.product_uuid);
      const history=await client.packedHistory(p.store_uuid,p.product_uuid);
      if(!current||!Array.isArray(history))throw Error("Native current price/history detail unavailable");
      return {batch:meta.latest_batch,pointer_path:h.path,size:h.size,stores_total:meta.source_counts.stores,
        product_links:meta.source_counts.products,searchable_products:meta.published_searchable_products,
        stores_page:stores.rows.length,keyword_hits:keyword.total,keyword_page:keyword.rows.length,
        discounts_page:discounts.rows.length,promotions_page:promotions.rows.length,
        current_price:!!current,history_array:Array.isArray(history),history_rows:history.length};
    },{expectedBatch:EXPECTED_BATCH,expectedBytes:EXPECTED_BYTES,pointer:POINTER});
    result=await Promise.race([resultPromise,new Promise((_,reject)=>setTimeout(()=>reject(new Error("Remote browser SQL queries timed out")),150000))]);
    const tab=page.locator('.nav-tab[data-target="tab-global-search"]');
    await tab.click({timeout:30000});
    await page.locator("#global-search-input").fill("雞排",{timeout:30000});
    await page.waitForTimeout(2500);
    const ui=await page.evaluate(()=>({visible:!document.querySelector("#tab-global-search")?.classList.contains("hidden"),
      text:document.querySelector("#global-products-grid")?.innerText.slice(0,300),
      batch:document.querySelector("#batch-time-text")?.innerText}));
    if(!ui.visible||!ui.text||/載入失敗|查詢失敗|無法取得|Database unavailable/.test(ui.text))
      fail("Interactive global search failed "+JSON.stringify(ui));
    if(pageErrors.length)fail("Uncaught browser JS errors "+JSON.stringify(pageErrors.slice(0,5)));
    if(hfFailed.length)fail("HF database requests failed "+JSON.stringify(hfFailed.slice(0,5)));
    await page.screenshot({path:"fr-live-506.png",fullPage:true});
    console.log("FR_506_PUBLIC_BROWSER_PASS="+JSON.stringify({...result,ui,js_errors:pageErrors,
      hf_request_errors:hfFailed,diagnostics:consoleLog.slice(-14)}));
  }catch(e){
    await page.screenshot({path:"fr-live-506-failure.png",fullPage:true}).catch(()=>{});
    console.error("FR_506_PUBLIC_BROWSER_FAIL="+JSON.stringify({reason:String(e),result,
      pageErrors:pageErrors.slice(0,8),hfFailed:hfFailed.slice(0,8),logs:consoleLog.slice(-20)}));
    process.exitCode=1;
  }finally{await browser.close();}
})().catch(e=>{console.error(e);process.exitCode=1});
