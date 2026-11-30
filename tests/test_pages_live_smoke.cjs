/** Exact published commit + usable homepage; no repeated full query suite. */
const {chromium}=require("playwright");
const fs=require("node:fs");
(async()=>{
  const expected=JSON.parse(fs.readFileSync("web/version.json","utf8"));
  const browser=await chromium.launch({headless:true,args:["--no-sandbox"]});
  const page=await browser.newPage({viewport:{width:1280,height:800}});
  const root=(process.env.FR_TEST_BASE||"https://fafagoback.github.io/FoodRadar/").replace(/\/?$/,"/");
  try{
    let seen=null;
    for(let n=0;n<12;n++){
      try{
        const r=await page.request.get(root+"version.json?check="+Date.now(),{timeout:10000});
        if(r.ok()){seen=await r.json();if(seen.commit===expected.commit&&seen.version===expected.version)break;}
      }catch(e){console.log(e.message);}
      await new Promise(r=>setTimeout(r,2000));
    }
    if(!seen||seen.commit!==expected.commit||seen.version!==expected.version)throw Error("Published version mismatch");
    await page.goto(root+"index.html?check="+Date.now(),{waitUntil:"domcontentloaded",timeout:30000});
    await page.waitForFunction(()=>{
      const batch=document.getElementById("batch-time-text")?.textContent?.trim()||"";
      const stat=document.getElementById("stat-big-discounts")?.textContent?.trim()||"";
      const grid=document.getElementById("discounts-grid")?.textContent?.trim()||"";
      return batch&&!/載入中|正在讀取|正在載入/.test(batch)&&stat&&!/載入中/.test(stat)&&grid.length>0;
    },null,{timeout:180000});
    const result=await page.evaluate(()=>({
      version:window.__APP_LOAD_TIME__,db:window.__FR_SQLITE_RELEASE__,error:window.__FR_LAST_LOAD_ERROR__,
      batch:document.getElementById("batch-time-text")?.textContent,
      stat:document.getElementById("stat-big-discounts")?.textContent,
      grid:document.getElementById("discounts-grid")?.textContent,
      controls:document.querySelectorAll("[data-sort-control]").length
    }));
    if(result.version!==expected.version||!result.db||result.db.batch<expected.batch||result.error||
      /失敗|逾時/.test(result.batch||"")||/待同步/.test(result.stat||"")||
      /資料暫時無法載入/.test(result.grid||"")||result.controls!==5)throw Error("Live homepage failed: "+JSON.stringify(result));
    console.log("FR_PAGES_LIVE_SMOKE_OK="+JSON.stringify({version:result.version,db:result.db,stat:result.stat}));
  }catch(e){console.error(e);await page.screenshot({path:"fr-pages-live-smoke.png",fullPage:true}).catch(()=>{});process.exitCode=1;}
  finally{await browser.close();}
})().catch(e=>{console.error(e);process.exitCode=1;});
