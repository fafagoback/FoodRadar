/* FRT-only coordinate control; all rendering and querying remains FR core. */
function frtHasLocation(){
  const f=APP_STATE.locationFilter;
  return Boolean(f?.enabled && [f.latitude,f.longitude,f.radiusKm].every(Number.isFinite)
    && Math.abs(f.latitude)<=90 && Math.abs(f.longitude)<=180 && f.radiusKm>=0.1 && f.radiusKm<=100);
}
function frtShowDataNotice(kind,error){
  const box=document.getElementById('frt-data-notice');
  const title=document.getElementById('frt-data-title');
  const detail=document.getElementById('frt-data-detail');
  if(!box||!title||!detail)return;
  if(!kind){box.classList.add('hidden');return;}
  const missing=/HTTP\s+404|metadata HTTP 404/i.test(String(error?.message||error||''));
  title.textContent=kind==='pending'||missing?'資料庫準備中，暫時無法查詢':'資料庫異常，暫時無法查詢';
  detail.textContent=kind==='pending'||missing
    ?'商品資料尚未就緒，請稍後再試。您仍可設定並記住經緯度。'
    :'目前無法讀取商品資料，請稍後再試或點選重新檢查資料。';
  box.classList.remove('hidden');
}
// Loading feedback is independent of the data query and never changes text color.
const FRT_LOADING_IDS=['batch-time-text','stat-big-discounts','stat-max-savings',
  'stat-new-stores','stat-total-stores','stat-new-products','stat-promotions',
  'new-stores-counter','new-products-counter','promos-counter','global-counter','discounts-counter'];
let frtLoading=null;
let frtExplicitSearch=false;
const FRT_SEARCH_RELOAD_KEY=(window.UBER_RADAR_CONFIG?.SINGLE_POINT?'fr':'frt')+'-explicit-search-v1';
function initFRTLoading(){
  for(const id of FRT_LOADING_IDS){
    const el=document.getElementById(id);
    if(!el)continue;
    const sync=()=>el.classList.toggle('frt-loading-text',/^(?:讀取|載入|計算)中[.…]*$/.test(el.textContent.trim()));
    sync();
    new MutationObserver(sync).observe(el,{childList:true,characterData:true,subtree:true});
  }
}
function frtBeginLoading(mode){
  const button=document.getElementById('btn-refresh');
  const status=document.getElementById('frt-load-status');
  const seconds=document.getElementById('frt-load-seconds');
  const label=button?.querySelector('span');
  const form=document.getElementById('frt-location-form');
  const controls=Array.from(form?.elements||[]).map(el=>[el,el.disabled]);
  const previous=APP_STATE.stats?.latest_batch||null;
  const started=performance.now();
  const message=mode==='refresh'?'更新中（保留原資料）':'讀取中';
  if(mode==='location'){
    document.documentElement.classList.add('frt-location-loading');
    for(const id of FRT_LOADING_IDS.slice(0,7)){
      const el=document.getElementById(id);
      if(el)el.textContent='讀取中…';
    }
  }
  const state={mode,previous,controls,button,label,status,seconds,started,timer:null};
  frtLoading=state;
  if(button){button.disabled=true;button.classList.add('frt-refresh-running');button.setAttribute('aria-busy','true');}
  for(const [el] of controls)el.disabled=true;
  if(status){status.textContent=message;status.classList.add('frt-loading-text');}
  const tick=()=>{
    const elapsed=Math.floor((performance.now()-started)/1000);
    if(seconds)seconds.textContent='（'+elapsed+' 秒）';
    if(label)label.textContent=(mode==='refresh'?'更新中':'讀取中')+'（'+elapsed+' 秒）';
  };
  tick();state.timer=setInterval(tick,1000);
  return state;
}
function frtEndLoading(state,ok){
  clearInterval(state.timer);
  if(frtLoading!==state)return;
  frtLoading=null;
  document.documentElement.classList.remove('frt-location-loading');
  const {button,label,status,seconds,controls,mode,previous}=state;
  const success=ok===true&&!window.__FR_LAST_LOAD_ERROR__;
  const same=success&&mode==='refresh'&&previous&&previous===APP_STATE.stats?.latest_batch;
  if(button){button.disabled=false;button.classList.remove('frt-refresh-running');button.removeAttribute('aria-busy');}
  for(const [el,disabled] of controls)el.disabled=disabled;
  if(label)label.textContent='更新資料';
  if(status){
    status.classList.remove('frt-loading-text');
    const noStores=success&&Number(APP_STATE.stats?.total_monitored_stores)===0;
    status.textContent=success?(noStores?'搜尋完成：此範圍內沒有收錄店家，請確認經緯度或擴大半徑。':same?'已是最新資料':mode==='refresh'?'更新完成':'讀取完成'):(mode==='refresh'?'更新失敗，請重試':'讀取失敗，請重試');
  }
  if(seconds)seconds.textContent='';
  // A refresh error may occur after partial stats are rendered. Restore the
  // last complete snapshot rather than leaving a mixed-batch dashboard.
  if(!success&&mode==='refresh'&&hasDashboardSnapshot())restoreDashboardSnapshot();
}
async function frtRunDashboard(task,mode){
  const state=frtBeginLoading(frtExplicitSearch?'location':mode);
  frtExplicitSearch=false;
  let ok=false;
  try{ok=await task();return ok;}
  finally{frtEndLoading(state,ok);}
}
function initFRTLocation(){
  const form=document.getElementById('frt-location-form');
  const lat=document.getElementById('frt-lat'),lon=document.getElementById('frt-lon'),radius=document.getElementById('frt-radius');
  const status=document.getElementById('frt-location-status');
  const locate=document.getElementById('frt-geolocate');
  const prefix=window.UBER_RADAR_CONFIG?.SINGLE_POINT?'fr':'frt';
  const key=prefix+'-location-v1';
  const tabKey=prefix+'-location-tab-v1';
  const remember=document.getElementById('frt-remember-location');
  const manual=document.getElementById('frt-manual');
  const toggle=document.getElementById('frt-manual-toggle');
  function setManual(open){
    manual.hidden=!open;toggle.setAttribute('aria-expanded',String(open));
    if(open)lat.focus();
  }
  toggle.addEventListener('click',()=>setManual(manual.hidden));
  initFRTLoading();
  try{frtExplicitSearch=sessionStorage.getItem(FRT_SEARCH_RELOAD_KEY)==='1';sessionStorage.removeItem(FRT_SEARCH_RELOAD_KEY);}catch{}
  const valid=(a,b,r)=>[a,b,r].every(Number.isFinite)&&Math.abs(a)<=90&&Math.abs(b)<=180&&r>=0.1&&r<=100;
  function sync(){
    const f=APP_STATE.locationFilter;
    lat.value=f.enabled?f.latitude:'';
    lon.value=f.enabled?f.longitude:'';
    radius.value=f.radiusKm||5;
    document.documentElement.classList.toggle('frt-location-ready',frtHasLocation()&&!window.FRT_DATA_PENDING);
    status.textContent='';
    setManual(false);
  }
  try{
    const saved=JSON.parse(localStorage.getItem(key)||'null');
    const tab=JSON.parse(sessionStorage.getItem(tabKey)||'null');
    remember.checked=Boolean(saved?.enabled&&valid(saved.latitude,saved.longitude,saved.radiusKm));
    const f=tab?.enabled&&valid(tab.latitude,tab.longitude,tab.radiusKm)?tab:saved;
    if(f?.enabled&&valid(f.latitude,f.longitude,f.radiusKm))APP_STATE.locationFilter=f;
  }catch{}
  function saveLocation(f){
    try{sessionStorage.setItem(tabKey,JSON.stringify(f));}catch{}
    try{
      if(remember.checked)localStorage.setItem(key,JSON.stringify(f));
      else localStorage.removeItem(key);
    }catch{}
  }
  remember.addEventListener('change',()=>{
    if(frtHasLocation())saveLocation(APP_STATE.locationFilter);
    else if(!remember.checked){try{localStorage.removeItem(key);}catch{}}
  });
  sync();
  if(window.FRT_DATA_PENDING)frtShowDataNotice('pending');
  document.getElementById('frt-data-retry')?.addEventListener('click',()=>window.location.reload());
  function feedback(message){
    status.textContent=message;
    const header=document.getElementById('inline-feedback');
    if(header)header.textContent=message;
  }
  let changing=false;
  function apply(next){
    if(changing||frtLoading||!next.enabled||!valid(next.latitude,next.longitude,next.radiusKm))return;
    // A deliberate search always starts a new document/SQLite worker and
    // fetches the latest HF pointer, even for the exact same coordinates.
    changing=true;
    feedback('');
    APP_STATE.locationFilter=next;
    saveLocation(next);
    sync();
    try{
      const stored=JSON.parse(sessionStorage.getItem(tabKey)||'null');
      if(!stored||stored.latitude!==next.latitude||stored.longitude!==next.longitude||stored.radiusKm!==next.radiusKm)
        throw Error('Location session unavailable');
      sessionStorage.setItem(FRT_SEARCH_RELOAD_KEY,'1');
    }catch(error){
      changing=false;
      feedback('瀏覽器無法儲存本次搜尋位置，請允許網站儲存後再試。');
      const visible=document.getElementById('frt-load-status');
      if(visible)visible.textContent='無法開始搜尋：請允許瀏覽器網站儲存。';
      return;
    }
    frtBeginLoading('location');
    window.location.reload();
  }
  form.addEventListener('submit',e=>{
    e.preventDefault();
    const a=lat.valueAsNumber,b=lon.valueAsNumber,r=radius.valueAsNumber;
    if(!valid(a,b,r)){feedback('請輸入有效經緯度及 0.1–100 公里範圍。');setManual(true);return;}
    apply({latitude:a,longitude:b,radiusKm:r,enabled:true});
  });
  locate.addEventListener('click',()=>{
    if(changing||frtLoading)return;
    if(!navigator.geolocation){feedback('此瀏覽器不支援定位，請手動輸入經緯度。');setManual(true);return;}
    locate.disabled=true;
    feedback('正在取得目前位置…');
    navigator.geolocation.getCurrentPosition(position=>{
      locate.disabled=false;
      const a=Number(position.coords.latitude.toFixed(6));
      const b=Number(position.coords.longitude.toFixed(6));
      const r=radius.valueAsNumber;
      if(changing||frtLoading)return;
      if(!valid(a,b,r)){feedback('請輸入有效的搜尋半徑（0.1–100 公里）。');return;}
      lat.value=a;lon.value=b;
      apply({latitude:a,longitude:b,radiusKm:r,enabled:true});
    },error=>{
      locate.disabled=false;
      if(changing)return;
      feedback(error.code===1?'未取得定位權限，請允許瀏覽器存取位置或手動輸入。':'無法取得目前位置，請重試或手動輸入。');
      setManual(true);
    },{enableHighAccuracy:false,timeout:15000,maximumAge:0});
  });
}
