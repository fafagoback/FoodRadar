const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const app=fs.readFileSync('web/app.js','utf8'),storage=fs.readFileSync('web/sqlite-storage.js','utf8');
for(const text of [app,storage])assert(!/restoreDashboardSnapshot|DASHBOARD_SNAPSHOT|__FR_RESTORE_SQLITE_META__|rememberRenderedView/.test(text));
assert(storage.includes('cache:"no-store"'));
const tabs=['discounts','new-stores','new-products','promos','global-products'];
for(const mode of ['navigate','reload','back_forward','discarded']){
  const els=new Map(),stored=new Map([['foodradar-view-v1:/test/',JSON.stringify({stats:{latest_batch:'old'},views:{discounts:['old']}})],['frt-location-v1','keep']]);
  let queried=0,resolveLoad;
  function element(id){
    if(!els.has(id))els.set(id,{textContent:'',style:{},attrs:{},children:[],classList:{add(){},remove(){},toggle(){}},setAttribute(k,v){this.attrs[k]=v;},removeAttribute(k){delete this.attrs[k];},closest(){return {tHead:{rows:[{cells:Array(8)}]}};},appendChild(e){this.children.push(e);},replaceChildren(...x){this.children=x;},addEventListener(){}});
    return els.get(id);
  }
  const window={location:{pathname:'/test/',href:'https://example.org/test/'},UBER_RADAR_CONFIG:{ENABLE_SQLITE:true},performance:{getEntriesByType:()=>[{type:mode}]}};
  const ctx=vm.createContext({console,URL,window,document:{currentScript:null,readyState:'loading',wasDiscarded:mode==='discarded',addEventListener(){},getElementById:element,createElement:t=>({tagName:t,children:[],appendChild(e){this.children.push(e);}})},sessionStorage:{getItem:k=>stored.get(k)||null,removeItem:k=>stored.delete(k)}});
  vm.runInContext(app,ctx);
  ctx.loadDashboardData=()=>{queried++;return new Promise(r=>resolveLoad=r);};
  const result=ctx.startDashboard();
  assert.equal(queried,1,mode+' must query fresh data');
  assert(!stored.has('foodradar-view-v1:/test/'));assert.equal(stored.get('frt-location-v1'),'keep');
  for(const id of ['stat-big-discounts','stat-new-stores','stat-new-products','stat-promotions'])assert.equal(element(id).textContent,'讀取中…');
  for(const prefix of tabs){assert.equal(element(prefix+'-grid').children[0].children[0].textContent,'讀取中…');assert.equal(element(prefix+'-grid').attrs['aria-busy'],'true');}
  assert.equal(vm.runInContext('APP_STATE.loadedTabs.size',ctx),1);
  assert.equal(vm.runInContext('APP_STATE.discounts.length',ctx),0);
  resolveLoad(true);
  result.then(ok=>assert.equal(ok,true)).catch(e=>{console.error(e);process.exitCode=1;});
}
console.log('PASS: same fresh loading for all five tabs, navigation/reload/discard, no restored DB or persisted product snapshots');
