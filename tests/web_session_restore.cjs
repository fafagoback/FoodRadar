const fs=require('node:fs');
const vm=require('node:vm');
const assert=require('node:assert/strict');
const app=fs.readFileSync('web/app.js','utf8');
const html=fs.readFileSync('web/index.html','utf8');
assert(!html.includes('window.location.reload()'),'No unconditional HTML reload');
const storage=fs.readFileSync('web/sqlite-storage.js','utf8');
assert(storage.includes('__FR_RESTORE_SQLITE_META__'),'Restored views pin the same immutable release');
const saved=new Map();
function setup(discarded=false,nav='navigate',location=null){
  const els=new Map(), docEvents={}, winEvents={};
  let reloads=0, checks=0, loads=0, tick;
  const element=id=>{
    if(!els.has(id))els.set(id,{textContent:'',value:'',dataset:{},classList:{toggle(){},add(){},remove(){}},
      addEventListener(name,fn){this[name]=fn;},querySelector(){return this.label||(this.label={textContent:''});}});
    return els.get(id);
  };
  const window={location:{pathname:'/test/',reload(){reloads++;}},__APP_LOAD_TIME__:'20261201093018-sql-old',
    performance:{getEntriesByType:()=>[{type:nav}]},UBER_RADAR_CONFIG:{ENABLE_SQLITE:true},
    addEventListener:(n,f)=>winEvents[n]=f};
  const context=vm.createContext({console,window,document:{readyState:'loading',wasDiscarded:discarded,visibilityState:'visible',
    addEventListener:(n,f)=>docEvents[n]=f,getElementById:element},
    sessionStorage:{getItem:k=>saved.get(k)||null,setItem:(k,v)=>saved.set(k,v),removeItem:k=>saved.delete(k)},
    setInterval:f=>{tick=f;},fetch:async()=>{checks++;return {ok:true,json:async()=>({version:'20261201093018-sql-new'})};}});
  vm.runInContext(app,context);
  if(location)vm.runInContext('APP_STATE.locationFilter='+JSON.stringify(location),context);
  context.updateStatsUI=s=>{context.s=s;vm.runInContext('APP_STATE.stats='+JSON.stringify(s),context);};
  for(const name of ['renderDiscounts','renderNewStores','renderNewProducts','renderPromotions','renderGlobalProducts'])context[name]=()=>{};
  context.switchTab=tab=>vm.runInContext('APP_STATE.currentTab='+JSON.stringify(tab),context);
  context.showToast=()=>{};
  context.loadDashboardData=async()=>{loads++;return true;};
  return {context,window,element,docEvents,winEvents,counts:()=>({reloads,checks,loads}),tick:()=>tick()};
}
const batch='20261201093018';
const pointer={format:'foodradar-relational-overlay-v9',path:'DB/previews/'+batch+'/1234567890abcdef/catalog.db',batch,size:10000,page_size:2048};
function fill(x){
  x.window.__FR_SQLITE_RELEASE__={batch};
  x.window.__FR_SQLITE_POINTER_META__=pointer;
  vm.runInContext("APP_STATE.stats={latest_batch:'"+batch+"',big_discounts_count:1};APP_STATE.discounts=[{product_name:'test'}];APP_STATE.discountsTotal=1;APP_STATE.loadedTabs.add('tab-discounts');rememberDashboard()",x.context);
}
(async()=>{
  const a=setup();fill(a);
  vm.runInContext('startVersionWatcher()',a.context);
  await new Promise(setImmediate);
  assert.equal(a.element('btn-refresh').label.textContent,'有新資料');
  a.docEvents.visibilitychange(); a.winEvents.pageshow({persisted:true}); a.tick();
  await new Promise(setImmediate);
  assert.equal(a.counts().reloads,0);
  assert.equal(a.counts().loads,0);
  a.context.document.visibilityState='hidden';
  const checks=a.counts().checks;a.tick();assert.equal(a.counts().checks,checks);
  const b=setup(true);
  assert.equal(await b.context.startDashboard(),true);
  assert.equal(b.counts().loads,0);
  assert.equal(vm.runInContext('APP_STATE.discounts[0].product_name',b.context),'test');
  assert.equal(b.window.__FR_RESTORE_SQLITE_META__.batch,batch);
  const c=setup(false,'reload');
  await c.context.startDashboard();
  assert.equal(c.counts().loads,1,'Explicit reload queries latest DB');
  assert.equal(c.window.__FR_RESTORE_SQLITE_META__,undefined);
  const d=setup(true,'navigate',{enabled:true,latitude:25.1,longitude:121.5,radiusKm:5});
  assert.equal(d.context.restoreDashboardSnapshot(),false,'Never restore a different location');
  fill(d);
  const e=setup(true,'navigate',{enabled:true,latitude:25.1,longitude:121.5,radiusKm:5});
  assert.equal(e.context.restoreDashboardSnapshot(),true,'Same FRT location restores');
  const f=setup(true,'navigate',{enabled:true,latitude:22.6,longitude:120.3,radiusKm:5});
  assert.equal(f.context.restoreDashboardSnapshot(),false,'Different FRT location cannot reuse data');
  e.window.FRT_DATA_PENDING=true;
  assert.equal(e.context.restoreDashboardSnapshot(),false,'No data when FRT is pending');
  console.log('PASS: visibility/timer/bfcache never reload, discard restore, explicit refresh, FRT coordinate isolation and pending guard');
})().catch(e=>{console.error(e);process.exitCode=1;});
