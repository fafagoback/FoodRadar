/**
 * FoodRadar - 前端分析儀表板核心互動邏輯
 * FoodRadar：資料從 Hugging Face Verified Raw 編譯為 GitHub Pages 靜態索引
 * 完整全資料集分頁展示 (每頁 50 筆，無截斷限制)
 * [Live Sync Support]
 */

const PAGE_SIZE = 50;
const LOCATION_STORAGE_KEY = 'foodradar-location-filter-v1';

let APP_STATE = {
  isServerMode: false,
  fastMode: false,
  loadedTabs: new Set(),
  currentTab: 'tab-discounts',
  stats: {},
  
  // Tab 1: 今日大特價
  rawDiscounts: [],
  discounts: [],
  discountsPage: 1,

  // Tab 2: 新進店家
  newStores: [],
  filteredStores: [],
  storesPage: 1,

  // Tab 3: 老店新菜
  newProducts: [],
  filteredProducts: [],
  productsPage: 1,

  // Tab 4: 促銷活動
  promotions: [],
  filteredPromotions: [],
  promosPage: 1,

  // Tab 5: 全庫檢索
  allProducts: [],
  globalProducts: [],
  globalPage: 1,
  globalTotalPages: 1,
  globalTotalItems: 0,

  historyMap: {},
  chartInstance: null,
  locationFilter: {
    latitude: null,
    longitude: null,
    radiusKm: 5,
    enabled: false
  },
  filters: {
    // Tab 1
    discountMinPct: 30,
    discountMinSavings: 0,
    discountSort: 'discount_desc',
    discountCategory: '全部',
    discountSearch: '',

    // Tab 2
    storeSearch: '',
    storeScope: 'new',
    storeCity: '全部',
    storeSort: 'new_desc',

    // Tab 3
    productSearch: '',
    productSort: 'new_desc',

    // Tab 4
    promoSearch: '',
    promoType: '全部',
    promoSort: 'price_asc',

    // Tab 5
    globalSearch: '',
    globalCity: '全部',
    globalSort: 'price_asc'
  }
};

// -----------------------------------------------------------------------------
// 0. 版本追蹤與即時發佈自動偵測
// -----------------------------------------------------------------------------
let CURRENT_VERSION = null;

async function checkVersionUpdate(isInitial = false) {
  try {
    const res = await fetch(`version.json?_t=${Date.now()}`, { cache: 'no-store' });
    if (!res.ok) return;
    const info = await res.json();
    if (!info || !info.version) return;

    if (isInitial) {
      CURRENT_VERSION = info.version;
      console.log(`[FoodRadar] 當前系統版本: ${CURRENT_VERSION} (${info.buildTime || '最新'})`);
      return;
    }

    if (CURRENT_VERSION && info.version !== CURRENT_VERSION) {
      console.log(`[FoodRadar] 發現新版本發佈: ${info.version} (目前: ${CURRENT_VERSION})，準備自動更新...`);
      showToast('發現新版本發佈', '系統正在為您載入最新版本...', 'external', 2500);
      setTimeout(() => {
        window.location.reload();
      }, 1200);
    }
  } catch (e) {
    // 忽略檢查錯誤 (例如離線時)
  }
}

function startVersionWatcher() {
  checkVersionUpdate(true);

  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') {
      checkVersionUpdate(false);
    }
  });

  setInterval(() => {
    checkVersionUpdate(false);
  }, 2 * 60 * 1000);
}

// -----------------------------------------------------------------------------
// 初始化啟動
async function bootstrap() {
  initTheme();
  loadLocationFilter();
  syncLocationFilterUI();
  initEventListeners();
  startVersionWatcher();
  await loadDashboardData();
  if (window.lucide) lucide.createIcons();
}

function validateLocationFilter(latitude, longitude, radiusKm) {
  if (String(latitude ?? '').trim() === '' || String(longitude ?? '').trim() === '') return '請同時輸入有效的緯度與經度。';
  const lat = Number(latitude);
  const lon = Number(longitude);
  const radius = Number(radiusKm);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return '請同時輸入有效的緯度與經度。';
  if (lat < -90 || lat > 90) return '緯度必須介於 -90 到 90。';
  if (lon < -180 || lon > 180) return '經度必須介於 -180 到 180。';
  if (!Number.isFinite(radius) || radius <= 0) return '範圍公里數必須大於 0。';
  return '';
}

function loadLocationFilter() {
  if (window.UBER_RADAR_CONFIG?.SINGLE_POINT) return;
  try {
    const saved = JSON.parse(localStorage.getItem(LOCATION_STORAGE_KEY) || 'null');
    if (!saved || !saved.enabled || validateLocationFilter(saved.latitude, saved.longitude, saved.radiusKm)) return;
    APP_STATE.locationFilter = {
      latitude: Number(saved.latitude),
      longitude: Number(saved.longitude),
      radiusKm: Number(saved.radiusKm),
      enabled: true
    };
  } catch (e) {
    localStorage.removeItem(LOCATION_STORAGE_KEY);
  }
}

function saveLocationFilter() {
  localStorage.setItem(LOCATION_STORAGE_KEY, JSON.stringify(APP_STATE.locationFilter));
}

function syncLocationFilterUI() {
  const filter = APP_STATE.locationFilter;
  const latInput = document.getElementById('location-latitude');
  const lonInput = document.getElementById('location-longitude');
  const radiusInput = document.getElementById('location-radius');
  if (latInput) latInput.value = filter.enabled ? filter.latitude : '';
  if (lonInput) lonInput.value = filter.enabled ? filter.longitude : '';
  if (radiusInput) radiusInput.value = filter.radiusKm || 5;
  const status = document.getElementById('location-filter-status');
  if (status) status.textContent = filter.enabled
    ? `顯示座標 ${filter.latitude.toFixed(6)}, ${filter.longitude.toFixed(6)} 周圍 ${filter.radiusKm} KM 內資料`
    : '目前顯示全台灣資料';
}

function calculateDistanceKm(latitude, longitude) {
  const filter = APP_STATE.locationFilter;
  const lat = Number(latitude);
  const lon = Number(longitude);
  if (!filter.enabled || !Number.isFinite(lat) || !Number.isFinite(lon)) return null;
  const toRad = value => value * Math.PI / 180;
  const dLat = toRad(lat - filter.latitude);
  const dLon = toRad(lon - filter.longitude);
  const a = Math.sin(dLat / 2) ** 2 + Math.cos(toRad(filter.latitude)) * Math.cos(toRad(lat)) * Math.sin(dLon / 2) ** 2;
  return 6371.0088 * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
}

function applyLocationFilter(items) {
  if (!APP_STATE.locationFilter.enabled) return [...(items || [])];
  return (items || []).map(item => {
    let lat = item.latitude;
    let lon = item.longitude;
    let d = item.distance_km;

    if ((!Number.isFinite(Number(lat)) || !Number.isFinite(Number(lon))) && APP_STATE.storeLocationMap) {
      const match = (item.store_id && APP_STATE.storeLocationMap.get(String(item.store_id))) ||
                    (item.store_uuid && APP_STATE.storeLocationMap.get(String(item.store_uuid))) ||
                    (item.store_name && APP_STATE.storeLocationMap.get(String(item.store_name))) ||
                    (item.name && APP_STATE.storeLocationMap.get(String(item.name)));
      if (match) {
        lat = match.latitude;
        lon = match.longitude;
        if (Number.isFinite(match.distance_km)) d = match.distance_km;
      }
    }

    const distanceKm = (d !== undefined && d !== null && Number.isFinite(Number(d)))
      ? Number(d)
      : calculateDistanceKm(lat, lon);

    return { ...item, latitude: lat, longitude: lon, distance_km: distanceKm };
  }).filter(item => Number.isFinite(item.distance_km) && item.distance_km <= APP_STATE.locationFilter.radiusKm);
}

function buildLocationSql(alias = 's') {
  const filter = APP_STATE.locationFilter;
  if (!filter.enabled) return { where: '1=1', distance: 'NULL', order: '' };
  const lat = Number(filter.latitude);
  const lon = Number(filter.longitude);
  const radius = Number(filter.radiusKm);
  const latDelta = radius / 111.32;
  const lonDelta = radius / Math.max(1, 111.32 * Math.cos(lat * Math.PI / 180));
  const distance = `(6371.0 * 2.0 * asin(sqrt(pow(sin(((${alias}.latitude - ${lat}) * 0.017453292519943295) / 2.0), 2) + cos(${lat} * 0.017453292519943295) * cos(${alias}.latitude * 0.017453292519943295) * pow(sin(((${alias}.longitude - ${lon}) * 0.017453292519943295) / 2.0), 2))))`;
  return {
    where: `${alias}.latitude IS NOT NULL AND ${alias}.longitude IS NOT NULL AND ${alias}.latitude BETWEEN ${lat - latDelta} AND ${lat + latDelta} AND ${alias}.longitude BETWEEN ${lon - lonDelta} AND ${lon + lonDelta} AND ${distance} <= ${radius}`,
    distance,
    order: 'distance_km ASC,'
  };
}

function distanceBadge(item) {
  if (!APP_STATE.locationFilter.enabled || !Number.isFinite(Number(item.distance_km))) return '';
  return `<span class="inline-flex items-center gap-1 text-[11px] font-medium text-emerald-600 dark:text-emerald-400"><i data-lucide="navigation" class="w-3 h-3"></i>${Number(item.distance_km).toFixed(1)} KM</span>`;
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', bootstrap);
} else {
  bootstrap();
}

// -----------------------------------------------------------------------------
// 0. Turso 直連客戶端 (HTTP Pipeline API)
// -----------------------------------------------------------------------------
async function executeTursoQuery(sql) {
  const cfg = window.UBER_RADAR_CONFIG;
  if (!cfg || !cfg.ENABLE_TURSO || !cfg.TURSO_DATABASE_URL || !cfg.TURSO_READONLY_TOKEN) {
    return null;
  }
  const cleanUrl = cfg.TURSO_DATABASE_URL.replace(/\/+$/, '');
  const pipelineUrl = `${cleanUrl}/v2/pipeline`;

  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), 12000);

  try {
    const res = await fetch(pipelineUrl, {
      method: 'POST',
      headers: {
        'Authorization': `Bearer ${cfg.TURSO_READONLY_TOKEN}`,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify({
        requests: [{ type: 'execute', stmt: { sql } }]
      }),
      signal: controller.signal
    });
    clearTimeout(timeoutId);

    if (!res.ok) {
      throw new Error(`Turso HTTP error: ${res.status}`);
    }

    const data = await res.json();
    if (data.results && data.results[0] && data.results[0].response && data.results[0].response.result) {
      const result = data.results[0].response.result;
      const cols = result.cols.map(c => c.name);
      return result.rows.map(row => {
        const item = {};
        row.forEach((cell, idx) => {
          item[cols[idx]] = cell.value;
        });
        return item;
      });
    }
    return [];
  } catch (err) {
    clearTimeout(timeoutId);
    console.warn('Turso query error:', err);
    return null;
  }
}

let PACKED_TURSO_CLIENT = null;
let storeSearchSequence = 0;
let discountsSearchSequence = 0;
let newProductsSearchSequence = 0;
let promotionsRequestSequence = 0;
async function getPackedTursoClient() {
  if (!PACKED_TURSO_CLIENT) PACKED_TURSO_CLIENT = await import((window.UBER_RADAR_CONFIG?.ENABLE_SQLITE ? './sqlite-catalog.js' : (window.UBER_RADAR_CONFIG?.ENABLE_STATIC ? './static-catalog.js' : './packed-turso.js')) + '?_t=' + (window.__APP_LOAD_TIME__ || 'v2'));
  return PACKED_TURSO_CLIENT;
}

function showDatabaseUnavailable(error, gridId) {
  console.error('FoodRadar dataset query failed:', error);
  if (!gridId) window.__FR_LAST_LOAD_ERROR__=String(error?.message||error);
  const message = /查詢範圍過大/.test(String(error?.message || ''))
    ? '查詢範圍太廣，請增加關鍵字或縮小地區；網站不會為此下載大量資料。'
    : '資料暫時無法載入，請稍後重新查詢。';
  for (const id of gridId ? [gridId] : ['discounts-grid','new-stores-grid','new-products-grid','promos-grid','global-products-grid']) {
    const el = document.getElementById(id);
    if (el) { el.style.opacity = '1'; el.innerHTML = '';
      const hint = document.createElement('p');hint.className='col-span-full py-12 text-center';
      hint.textContent=message;el.append(hint); }
  }
  if (!gridId) {
    updateStatsUI({latest_batch_formatted:'資料庫載入失敗',intelligence_unavailable:true});
    for (const id of ['stat-total-stores','stat-total-products']) document.getElementById(id).textContent = '資料暫時無法取得';
  }
  return false;
}
async function loadFromTurso() {
  try {
    window.__FR_LAST_LOAD_ERROR__=null;
    const client = await getPackedTursoClient();
    APP_STATE.loadedTabs = new Set(['tab-discounts']);
    if (await client.hasWebIndex()) {
      APP_STATE.fastMode = true;
      const [meta,summary] = await Promise.all([client.metadata(),client.fastSummary()]);
      const discountRequest = fetchDiscounts(1);
      if (typeof client.discountCount === 'function') {
        APP_STATE.discountsTotal = await client.discountCount({
          keyword:APP_STATE.filters.discountSearch.trim(),category:APP_STATE.filters.discountCategory,
          minDiscount:APP_STATE.filters.discountMinPct,minSavings:APP_STATE.filters.discountMinSavings,
          location:APP_STATE.locationFilter
        });
      } else {
        if (await discountRequest === false) return false;
      }
      updateStatsUI({
        latest_batch:meta.latest_batch,
        latest_batch_formatted:meta.latest_processed_at || formatBatchDate(meta.latest_batch),
        active_products:Number(meta.published_searchable_products || meta.active_products || 0),
        current_verified_products:Number(meta.current_verified_products || 0),
        active_comparable_products:Number(meta.active_comparable_products || 0),
        seven_day_reference_products:Number(meta.seven_day_reference_products || 0),
        seven_day_verified_dates:meta.seven_day_verified_dates || [],
        seven_day_history_incomplete:Boolean(meta.seven_day_history_incomplete),
        active_platform_promotions:Number(meta.active_platform_promotions || 0),
        total_monitored_stores:Number(meta.source_counts?.stores || 0),
        total_monitored_products:Number(meta.source_counts?.products || 0),
        big_discounts_count:Number(APP_STATE.discountsTotal || 0),
        new_stores_count:Number(summary.stores || 0),
        new_products_count:Number(summary.newProducts || 0),
        promotions_count:Number(summary.promotions || 0),
        max_savings_twd:Number(summary.maxSavings || 0)
      });
      if (await discountRequest === false) return false;
      return true;
    }
    APP_STATE.fastMode = false;
    const packed = await client.loadPackedDashboard(APP_STATE.locationFilter);
    const counts = packed.meta.source_counts || {};
    APP_STATE.storeLocationMap = new Map();
    for (const store of packed.stores || []) {
      const info = {latitude:Number(store.latitude),longitude:Number(store.longitude),distance_km:Number(store.distance_km)};
      for (const key of [store.store_uuid,store.store_id,store.store_name,store.name]) if (key) APP_STATE.storeLocationMap.set(String(key),info);
    }
    APP_STATE.allProducts = packed.products;
    const results = await Promise.all([fetchNewStores(1),fetchGlobalProducts(1),fetchDiscounts(1),fetchNewProducts(1),fetchPromotions(1)]);
    if (results.some(result => result === false)) throw new Error('Dashboard query failed');
    const discounts = APP_STATE.discounts || [];
    updateStatsUI({latest_batch:packed.meta.latest_batch,
      latest_batch_formatted:packed.meta.latest_processed_at || formatBatchDate(packed.meta.latest_batch),
      active_products: Number(packed.meta.active_products || 0),
      current_verified_products: Number(packed.meta.current_verified_products || 0),
      active_comparable_products: Number(packed.meta.active_comparable_products || 0),
      seven_day_reference_products: Number(packed.meta.seven_day_reference_products || 0),
      archive_30pct_candidates: Number(packed.meta.archive_30pct_candidates || 0),
      archive_reference_products: Number(packed.meta.archive_reference_products || 0),
      seven_day_verified_dates: packed.meta.seven_day_verified_dates || [],
      seven_day_history_incomplete: Boolean(packed.meta.seven_day_history_incomplete),
      active_platform_promotions: Number(packed.meta.active_platform_promotions || 0),
      total_monitored_stores:Number(counts.stores || packed.stores.length),
      total_monitored_products:Number(counts.products || packed.products.length),
      big_discounts_count:discounts.length,new_stores_count:(APP_STATE.filteredStores || []).length,
      new_products_count:(APP_STATE.filteredProducts || []).length,promotions_count:(APP_STATE.filteredPromotions || []).length,
      max_savings_twd:discounts.reduce((best,item)=>Math.max(best,Number(item.savings_amount)||0),0)});
    return true;
  } catch (error) { return showDatabaseUnavailable(error); }
}
async function loadDashboardData() {
  if (!window.UBER_RADAR_CONFIG?.ENABLE_STATIC && !window.UBER_RADAR_CONFIG?.ENABLE_TURSO) return showDatabaseUnavailable(new Error('FoodRadar static dataset is not configured'));
  return loadFromTurso();
}
// -----------------------------------------------------------------------------
// 2. 更新統計指標 UI
// -----------------------------------------------------------------------------
function updateStatsUI(stats) {
  APP_STATE.stats = stats;
  document.getElementById('batch-time-text').textContent = stats.latest_batch_formatted || stats.latest_batch || '已載入';
  document.getElementById('stat-big-discounts').textContent = (stats.big_discounts_count ?? 0).toLocaleString();
  const coverage = document.getElementById('discounts-coverage');
  if (coverage) {
    if (stats.intelligence_unavailable) {
      coverage.textContent = '無法驗證本批可比較價格，請稍後重試。';
    } else {
      const current = Number(stats.active_products || 0);
      const promos = Number(stats.active_platform_promotions || 0);
      const week = Number(stats.seven_day_reference_products || 0);
      const days = (stats.seven_day_verified_dates || []).length;
      coverage.textContent = `目前已收錄可搜尋商品 ${current.toLocaleString()} 件，其中最近採集批次確認可外送 ${Number(stats.current_verified_products || 0).toLocaleString()} 件；${week.toLocaleString()} 件具有七日價格比較基準；最近七天有 ${days} 個菜單價格採集日；${promos.toLocaleString()} 件屬平台促銷。`;
      if (stats.seven_day_history_incomplete) {
        coverage.textContent += ' 注意：七日菜單價格紀錄不足，降價為菜單報價比較，並非外送下單保證。';
      }
    }
  }
  document.getElementById('stat-new-stores').textContent = (stats.new_stores_count ?? stats.total_stores ?? 0).toLocaleString();
  document.getElementById('stat-new-products').textContent = (stats.new_products_count ?? 0).toLocaleString();
  document.getElementById('stat-promotions').textContent = (stats.promotions_count ?? 0).toLocaleString();

  document.getElementById('stat-max-savings').textContent = stats.max_savings_twd > 0 ? `現省最高 $${stats.max_savings_twd}` : '尚無同批次統計';
  if (stats.intelligence_unavailable) {
    for (const id of ['stat-big-discounts', 'stat-new-stores', 'stat-new-products', 'stat-promotions']) document.getElementById(id).textContent = '待同步';
  }
  document.getElementById('stat-total-stores').textContent = `總監控 ${(stats.total_monitored_stores || stats.total_stores || 0).toLocaleString()} 間`;
  document.getElementById('stat-total-products').textContent = `歷史累積 ${(stats.total_monitored_products || stats.total_products || 0).toLocaleString()} 項（含已下架）`;
}

// -----------------------------------------------------------------------------
// 通用分頁控制條產生器 (每頁 50 筆)
// -----------------------------------------------------------------------------
function renderPaginationComponent({
  containerId,
  currentPage,
  totalPages,
  totalItems,
  pageSize = PAGE_SIZE,
  hasNextPage = false,
  onPageChange
}) {
  const container = document.getElementById(containerId);
  if (!container) return;

  const numTotalItems = typeof totalItems === 'number' ? totalItems : (parseInt(totalItems, 10) || 0);

  if ((totalItems === 0 || totalItems === '0') && !hasNextPage && totalPages <= 1) {
    container.innerHTML = '';
    return;
  }

  if (currentPage === 1 && !hasNextPage && (totalPages <= 1 || (numTotalItems > 0 && numTotalItems <= pageSize))) {
    if (numTotalItems > 0) {
      container.innerHTML = `
        <div class="w-full flex items-center justify-between text-xs text-slate-500 dark:text-slate-400 py-3 border-t border-slate-100 dark:border-slate-800">
          <div>共 <strong class="font-mono text-slate-700 dark:text-slate-200">${typeof totalItems === 'number' ? totalItems.toLocaleString() : totalItems}</strong> 筆</div>
        </div>
      `;
    } else {
      container.innerHTML = '';
    }
    return;
  }

  const startIdx = (currentPage - 1) * pageSize + 1;
  const endIdx = typeof totalItems === 'number' ? Math.min(currentPage * pageSize, totalItems) : `${currentPage * pageSize}`;
  const totalDisplay = typeof totalItems === 'number' ? totalItems.toLocaleString() : totalItems;
  const canGoNext = hasNextPage || (totalPages && currentPage < totalPages);

  let html = `
    <div class="w-full flex flex-col sm:flex-row items-center justify-between gap-3 text-xs text-slate-500 dark:text-slate-400 py-3 border-t border-slate-100 dark:border-slate-800">
      <div>
        顯示第 <strong class="font-mono text-slate-700 dark:text-slate-200">${startIdx.toLocaleString()}</strong> - <strong class="font-mono text-slate-700 dark:text-slate-200">${typeof endIdx === 'number' ? endIdx.toLocaleString() : endIdx}</strong> 筆
        ${totalDisplay ? `，共 <strong class="font-mono text-slate-700 dark:text-slate-200">${totalDisplay}</strong> 筆` : ''} 
        (第 <strong class="font-mono text-slate-700 dark:text-slate-200">${currentPage}</strong>${totalPages && totalPages > 1 ? ` / ${totalPages}` : ''} 頁)
      </div>
      <div class="flex items-center gap-1 flex-wrap justify-center">
  `;

  // First page & Prev button
  if (currentPage > 1) {
    html += `<button onclick="${onPageChange}(1)" class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 hover:bg-slate-100 dark:hover:bg-slate-800 text-slate-600 dark:text-slate-300 font-medium transition-colors">首頁</button>`;
    html += `<button onclick="${onPageChange}(${currentPage - 1})" class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 hover:bg-slate-100 dark:hover:bg-slate-800 text-slate-600 dark:text-slate-300 font-medium transition-colors">上一頁</button>`;
  } else {
    html += `<button disabled class="px-2.5 py-1 rounded-lg border border-slate-100 dark:border-slate-800 text-slate-300 dark:text-slate-700 cursor-not-allowed">上一頁</button>`;
  }

  // Page numbers (smart window)
  const effTotalPages = totalPages || (canGoNext ? currentPage + 1 : currentPage);
  const maxButtons = 5;
  let startPage = Math.max(1, currentPage - Math.floor(maxButtons / 2));
  let endPage = Math.min(effTotalPages, startPage + maxButtons - 1);
  if (endPage - startPage + 1 < maxButtons) {
    startPage = Math.max(1, endPage - maxButtons + 1);
  }

  for (let p = startPage; p <= endPage; p++) {
    if (p === currentPage) {
      html += `<button class="px-3 py-1 rounded-lg bg-emerald-600 text-white font-bold font-mono shadow-sm shadow-emerald-600/20">${p}</button>`;
    } else {
      html += `<button onclick="${onPageChange}(${p})" class="px-3 py-1 rounded-lg border border-slate-200 dark:border-slate-700 hover:bg-slate-100 dark:hover:bg-slate-800 text-slate-600 dark:text-slate-300 font-mono transition-colors">${p}</button>`;
    }
  }

  // Next and Last buttons
  if (canGoNext) {
    html += `<button onclick="${onPageChange}(${currentPage + 1})" class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 hover:bg-slate-100 dark:hover:bg-slate-800 text-slate-600 dark:text-slate-300 font-medium transition-colors">下一頁</button>`;
    if (totalPages && totalPages > 1) {
      html += `<button onclick="${onPageChange}(${totalPages})" class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 hover:bg-slate-100 dark:hover:bg-slate-800 text-slate-600 dark:text-slate-300 font-medium transition-colors">末頁</button>`;
    }
  } else {
    html += `<button disabled class="px-2.5 py-1 rounded-lg border border-slate-100 dark:border-slate-800 text-slate-300 dark:text-slate-700 cursor-not-allowed">下一頁</button>`;
  }

  // Quick jump input
  if (totalPages && totalPages > 5) {
    html += `
      <div class="flex items-center gap-1 ml-1 text-slate-400">
        <span>跳至</span>
        <input type="number" min="1" max="${totalPages}" class="w-12 px-1 py-0.5 text-center font-mono rounded border border-slate-200 dark:border-slate-700 bg-slate-50 dark:bg-slate-800 text-slate-800 dark:text-slate-100 text-xs" onkeydown="if(event.key==='Enter'){const v=parseInt(this.value);if(v>=1&&v<=${totalPages})${onPageChange}(v);}" placeholder="${currentPage}">
        <span>頁</span>
      </div>
    `;
  }

  html += `</div></div>`;
  container.innerHTML = html;
}

function smoothScrollToTab(tabId) {
  const el = document.getElementById(tabId);
  if (el) {
    el.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }
}

// -----------------------------------------------------------------------------
// 3. TAB 1: 今日大特價 (-30%+) (每頁 50 筆)
// -----------------------------------------------------------------------------
async function fetchDiscounts(page = 1) {
  const requestId = ++discountsSearchSequence;
  APP_STATE.discountsPage = page;
  const { discountMinPct, discountMinSavings, discountSort, discountCategory, discountSearch } = APP_STATE.filters;

  let items = [];
  let fetchedRemote = false;

  if (APP_STATE.fastMode) {
    try {
      const client = await getPackedTursoClient();
      const response = await client.searchProductsPage({
        kind:'discounts',page,keyword:discountSearch.trim(),category:discountCategory,
        minDiscount:discountMinPct,minSavings:discountMinSavings,sort:discountSort,
        location:APP_STATE.locationFilter
      });
      if (requestId !== discountsSearchSequence) return;
      APP_STATE.discounts = response.rows;
      APP_STATE.discountsTotal = response.total;
      APP_STATE.discountsHasNext=response.hasNext;
      renderDiscounts();
      return true;
    } catch(err) {
      if (requestId !== discountsSearchSequence) return;
      return showDatabaseUnavailable(err,'discounts-grid');
    }
  }

  // 若輸入關鍵字且啟用了 Turso，直接使用倒排索引向 Turso 全庫檢索（無筆數截斷）
  if (window.UBER_RADAR_CONFIG?.ENABLE_TURSO) {
    try {
      const client = await getPackedTursoClient();
      const remote = await client.searchPacked({
        keyword: discountSearch.trim(),
        minDiscount: discountMinPct,
        location: APP_STATE.locationFilter,
        limit: 50000
      });
      if (remote && Array.isArray(remote)) {
        items = remote;
        fetchedRemote = true;
      }
    } catch (err) {
      if (requestId !== discountsSearchSequence) return;
      return showDatabaseUnavailable(err, 'discounts-grid');
    }
  }

  if (requestId !== discountsSearchSequence) return;
  if (!fetchedRemote) {
    items = applyLocationFilter(APP_STATE.rawDiscounts && APP_STATE.rawDiscounts.length > 0 ? APP_STATE.rawDiscounts : (APP_STATE.discounts || []));
  }

  items = items.filter(item => {
    if (!item.current_price || item.current_price <= 0 || !isVerifiedPriceDeal(item)) return false;
    if (item.discount_pct < discountMinPct) return false;
    if (item.savings_amount < discountMinSavings) return false;
    if (discountCategory !== '全部' && !item.category_name?.includes(discountCategory)) return false;
    if (!matchesProductKeyword(item, discountSearch)) return false;
    return true;
  });

  sortProductRows(items, discountSort, 'discounts');

  APP_STATE.discounts = items;
  renderDiscounts();
}


function changeDiscountsPage(page) {
  fetchDiscounts(page);
  smoothScrollToTab('tab-discounts');
}

function renderDiscounts() {
  const container = document.getElementById('discounts-grid');
  const emptyView = document.getElementById('discounts-empty');
  const items = APP_STATE.discounts || [];
  const page = APP_STATE.discountsPage || 1;
  const unknownTotal = APP_STATE.fastMode && APP_STATE.discountsTotal == null;
  const total = APP_STATE.fastMode ? (APP_STATE.discountsTotal ?? items.length) : items.length;
  const totalPages = unknownTotal ? page+(APP_STATE.discountsHasNext?1:0) : (Math.ceil(total / PAGE_SIZE) || 1);

  const statMaxSavingsEl = document.getElementById('stat-max-savings');
  if (statMaxSavingsEl && items.length > 0) {
    // Keep the headline statistic tied to the dashboard's unfiltered default query.
    const maxSavings = Number(APP_STATE.stats?.max_savings_twd || 0);
    statMaxSavingsEl.textContent = maxSavings > 0 ? `現省最高 ${Math.round(maxSavings)}` : '尚無同批次統計';
  }

  if (total === 0) {
    container.innerHTML = '';
    emptyView.classList.remove('hidden');
    renderPaginationComponent({
      containerId: 'discounts-pagination',
      currentPage: 1,
      totalPages: 0,
      totalItems: 0,
      pageSize: PAGE_SIZE,
      onPageChange: 'changeDiscountsPage'
    });
    return;
  }

  emptyView.classList.add('hidden');
  const offset = (page - 1) * PAGE_SIZE;
  const pageItems = APP_STATE.fastMode ? items : items.slice(offset, offset + PAGE_SIZE);

  container.innerHTML = pageItems.map(item => {
    const orderUrl = item.order_action_url || '#';
    const hasPromo = item.promo_type && item.promo_type !== '無';
    const ratingBadge = item.rating_value
      ? `<span class="shrink-0 inline-flex items-center gap-1.5 rounded-full bg-amber-50 dark:bg-amber-950/50 px-2.5 py-1.5 text-xs font-bold text-amber-700 dark:text-amber-300 whitespace-nowrap" title="店家評分">
          <i data-lucide="star" class="w-3.5 h-3.5 fill-amber-400 text-amber-400"></i>
          ${escapeHtml(String(item.rating_value))} (${escapeHtml(String(item.review_count || 0))})
        </span>` : '';

    return `
      <article class="radar-card group flex h-full flex-col justify-between rounded-3xl border border-slate-200 dark:border-slate-700 bg-white dark:bg-slate-900 p-5 sm:p-6 shadow-sm overflow-hidden">
        <div>
          <div class="flex items-start justify-between gap-3">
            <div class="flex min-w-0 flex-1 items-start gap-3">
              <span class="flex h-10 w-10 shrink-0 items-center justify-center rounded-xl bg-emerald-50 dark:bg-emerald-950/50 text-emerald-700 dark:text-emerald-300">
                <i data-lucide="store" class="h-5 w-5"></i>
              </span>
              <div class="min-w-0 flex-1">
                ${distanceBadge(item)}
                <h3 class="text-lg sm:text-xl font-extrabold leading-snug tracking-tight text-slate-900 dark:text-white break-words [overflow-wrap:anywhere]" title="${escapeHtml(item.store_name)}">
                  ${escapeHtml(item.store_name)}
                </h3>
              </div>
            </div>
            ${ratingBadge}
          </div>

          <h4 class="mt-4 text-xl font-bold leading-snug text-slate-900 dark:text-slate-50 line-clamp-2 group-hover:text-emerald-700 dark:group-hover:text-emerald-300 transition-colors" title="${escapeHtml(item.product_name)}">
            ${escapeHtml(item.product_name)}
          </h4>
          ${item.description ? `<p class="mt-2 text-xs leading-relaxed text-slate-500 dark:text-slate-400 line-clamp-2">${escapeHtml(item.description)}</p>` : ''}
        </div>

        <div class="mt-5 space-y-3 border-t border-slate-100 dark:border-slate-800 pt-4">
          <div class="rounded-2xl bg-rose-50 dark:bg-rose-950/30 px-4 py-4" title="以近 7 天最高實質單價比較">
            <div class="mb-2 text-sm font-bold text-slate-700 dark:text-slate-200">實質單價</div>
            <div class="flex flex-wrap items-baseline gap-x-2.5 gap-y-2">
              <span class="text-base font-semibold text-slate-400 dark:text-slate-500 line-through whitespace-nowrap">${window.UBER_DATA_CONTRACT.unitMoney(item.original_price)}</span>
              <span class="text-base font-semibold text-slate-400 dark:text-slate-500">→</span>
              <strong class="text-3xl sm:text-4xl font-black tracking-tight text-red-600 dark:text-red-400 whitespace-nowrap">${window.UBER_DATA_CONTRACT.unitMoney(item.current_price)}</strong>
              <span class="inline-flex shrink-0 items-center rounded-full bg-red-600 px-3 py-1.5 text-sm font-black text-white whitespace-nowrap">↓${Number(item.discount_pct).toLocaleString('zh-TW', {maximumFractionDigits: 1})}%</span>
            </div>
          </div>

          <div class="flex flex-wrap items-center gap-2">
            <span class="inline-flex items-center gap-1.5 rounded-full bg-emerald-50 dark:bg-emerald-950/50 px-3 py-1.5 text-sm font-bold text-emerald-700 dark:text-emerald-300">
              <i data-lucide="tag" class="h-3.5 w-3.5"></i>
              每件省 ${window.UBER_DATA_CONTRACT.unitMoney(item.savings_amount)}
            </span>
            ${hasPromo ? `
              <span class="inline-flex items-center gap-1.5 rounded-full border border-purple-100 dark:border-purple-800 bg-purple-50 dark:bg-purple-950/50 px-3 py-1.5 text-sm font-bold text-purple-700 dark:text-purple-300">
                <i data-lucide="gift" class="h-3.5 w-3.5"></i>
                ${escapeHtml(item.promo_type)}
              </span>
            ` : ''}
          </div>

          <div class="grid grid-cols-2 gap-2.5 pt-2">
            <button type="button" data-action="history" data-args="${escapeHtml(JSON.stringify([item.store_uuid || item.store_id || '', item.product_uuid || item.product_id, item.product_name, item.store_name, orderUrl]))}" class="flex min-w-0 items-center justify-center gap-1.5 rounded-xl bg-slate-100 dark:bg-slate-800 px-3 py-3 text-sm font-semibold text-slate-700 dark:text-slate-200 hover:bg-slate-200 dark:hover:bg-slate-700 transition-colors">
              <i data-lucide="line-chart" class="h-4 w-4 shrink-0"></i>
              價格走勢
            </button>
            <a href="${escapeHtml(safeOrderUrl(orderUrl))}" target="_blank" rel="noopener noreferrer" data-action="order" data-args="${escapeHtml(JSON.stringify([orderUrl, item.product_name, item.store_name]))}" class="flex min-w-0 items-center justify-center gap-1.5 rounded-xl bg-emerald-600 hover:bg-emerald-700 px-3 py-3 text-sm font-bold text-white shadow-md shadow-emerald-600/15 transition-all active:scale-95">
              前往下單
              <i data-lucide="external-link" class="h-4 w-4 shrink-0"></i>
            </a>
          </div>
        </div>
      </article>
    `;
  }).join('');

  renderPaginationComponent({
    containerId: 'discounts-pagination',
    currentPage: page,
    totalPages: totalPages,
    totalItems: unknownTotal ? null : total,
    hasNextPage: APP_STATE.discountsHasNext || false,
    pageSize: PAGE_SIZE,
    onPageChange: 'changeDiscountsPage'
  });

  lucide.createIcons();
}

// -----------------------------------------------------------------------------
// 4. TAB 2: 新進店家速報 (New Stores) (每頁 50 筆)
// -----------------------------------------------------------------------------
async function fetchNewStores(page = 1) {
  const sequence = ++storeSearchSequence;
  APP_STATE.storesPage = page;
  const { storeSearch, storeCity, storeSort } = APP_STATE.filters;
  let items = applyLocationFilter(APP_STATE.newStores || []);
  if (APP_STATE.fastMode) {
    try {
      const client=await getPackedTursoClient();
      const result=await client.searchStoresPage({page,keyword:storeSearch,city:storeCity,
        newOnly:APP_STATE.filters.storeScope !== 'all',sort:storeSort,location:APP_STATE.locationFilter});
      if (sequence !== storeSearchSequence) return;
      APP_STATE.filteredStores=result.rows;
      APP_STATE.storesTotal=result.total;
      APP_STATE.storesHasNext=result.hasNext;
      renderNewStores();
      return true;
    } catch(err) {if(sequence===storeSearchSequence)return showDatabaseUnavailable(err,'new-stores-grid');return;}
  }

  if (window.UBER_RADAR_CONFIG && window.UBER_RADAR_CONFIG.ENABLE_TURSO) {
    try {
      const client = await getPackedTursoClient();
      const stores = await client.searchStores({
        keyword: storeSearch,
        newOnly: APP_STATE.filters.storeScope !== 'all',
        location: APP_STATE.locationFilter,
        limit: 50000
      });
      items = stores || [];
    } catch (e) {
      if (sequence !== storeSearchSequence) return;
      return showDatabaseUnavailable(e, 'new-stores-grid');
    }
  }

  if (sequence !== storeSearchSequence) return;
  // 地區篩選
  if (storeCity && storeCity !== '全部') {
    items = items.filter(s => matchCityInMemory(s, storeCity));
  }

  // 關鍵字搜尋 (若 Turso 未開啟或本地備用篩選)
  if (storeSearch && !window.UBER_RADAR_CONFIG?.ENABLE_TURSO) {
    const kw = storeSearch.toLowerCase();
    items = items.filter(s => 
      (s.store_name && s.store_name.toLowerCase().includes(kw)) ||
      (s.locality && s.locality.toLowerCase().includes(kw)) ||
      (s.street_address && s.street_address.toLowerCase().includes(kw))
    );
  }

  // 排序
  if (storeSort === 'rating_desc') {
    items.sort((a, b) => (b.rating_value || 0) - (a.rating_value || 0) || (b.review_count || 0) - (a.review_count || 0));
  } else if (storeSort === 'reviews_desc') {
    items.sort((a, b) => (b.review_count || 0) - (a.review_count || 0) || (b.rating_value || 0) - (a.rating_value || 0));
  } else if (storeSort === 'items_desc') {
    items.sort((a, b) => (b.total_menu_items || 0) - (a.total_menu_items || 0));
  } else if (storeSort.startsWith('store_name_') || storeSort === 'name_asc') {
    const dir=storeSort.endsWith('_asc')?1:-1;
    items.sort((a,b)=>dir*(a.store_name||'').localeCompare(b.store_name||'','zh-TW-u-co-stroke'));
  } else if (storeSort.startsWith('new_')) {
    const dir=storeSort.endsWith('_asc')?1:-1;
    items.sort((a,b)=>dir*((Date.parse(a.first_seen)||0)-(Date.parse(b.first_seen)||0)));
  } else if (storeSort.endsWith('_asc')) {
    const key=({rating_asc:'rating_value',reviews_asc:'review_count',items_asc:'total_menu_items'})[storeSort];
    if(key)items.sort((a,b)=>(Number(a[key])||0)-(Number(b[key])||0));
  }

  APP_STATE.filteredStores = items;
  renderNewStores();
}

function changeStoresPage(page) {
  fetchNewStores(page);
  smoothScrollToTab('tab-stores');
}

function renderNewStores() {
  const container = document.getElementById('new-stores-grid');
  const emptyView = document.getElementById('new-stores-empty');
  const items = APP_STATE.filteredStores || [];
  const page = APP_STATE.storesPage || 1;
  const unknownTotal = APP_STATE.fastMode && APP_STATE.storesTotal == null;
  const total = APP_STATE.fastMode ? (APP_STATE.storesTotal ?? items.length) : items.length;
  const totalPages = unknownTotal ? page+(APP_STATE.storesHasNext?1:0) : (Math.ceil(total / PAGE_SIZE) || 1);

  const counterEl = document.getElementById('new-stores-counter');
  if (counterEl) {
    counterEl.textContent = unknownTotal ? `至少 ${((page-1)*PAGE_SIZE+items.length).toLocaleString()} 間店家` : `${total.toLocaleString()} 間店家`;
  }

  if (total === 0) {
    container.innerHTML = '';
    emptyView.classList.remove('hidden');
    const emptyMsgEl = emptyView.querySelector('p');
    if (emptyMsgEl) {
      if (APP_STATE.locationFilter.enabled) {
        emptyMsgEl.textContent = `目前鎖定座標周圍 ${APP_STATE.locationFilter.radiusKm} KM 內查無店家，請嘗試放大範圍或點選「顯示全台」。`;
      } else {
        emptyMsgEl.textContent = `請嘗試變更搜尋關鍵字或切換地區篩選`;
      }
    }
    renderPaginationComponent({
      containerId: 'new-stores-pagination',
      currentPage: 1,
      totalPages: 0,
      totalItems: 0,
      pageSize: PAGE_SIZE,
      onPageChange: 'changeStoresPage'
    });
    return;
  }

  emptyView.classList.add('hidden');
  const offset = (page - 1) * PAGE_SIZE;
  const pageItems = APP_STATE.fastMode ? items : items.slice(offset, offset + PAGE_SIZE);

  container.innerHTML = pageItems.map(store => {
    const ratingHtml = store.rating_value 
      ? `<span class="inline-flex items-center gap-1 text-xs text-amber-500 font-bold bg-amber-50 dark:bg-amber-950/80 px-2 py-0.5 rounded-lg"><i data-lucide="star" class="w-3.5 h-3.5 fill-amber-400"></i>${store.rating_value} (${store.review_count || 0})</span>` 
      : '<span class="text-xs text-slate-400">尚無評分</span>';

    return `
      <div class="radar-card bg-white dark:bg-slate-900 rounded-2xl p-5 border border-emerald-100 dark:border-emerald-950/60 shadow-sm flex flex-col justify-between group">
        <div>
          <div class="flex items-start justify-between gap-2 mb-2">
            <span class="inline-flex items-center gap-1 px-2.5 py-0.5 rounded-full text-xs font-bold text-white bg-emerald-600">
              <i data-lucide="sparkles" class="w-3 h-3"></i>${APP_STATE.filters.storeScope === 'all' ? '目前可查詢' : '近七日首次發現'}
            </span>
            ${ratingHtml}
          </div>

          <h3 class="text-lg font-bold text-slate-900 dark:text-white group-hover:text-emerald-600 dark:group-hover:text-emerald-400 transition-colors">
            ${escapeHtml(store.store_name)}
          </h3>

          <div class="mt-2 space-y-1 text-xs text-slate-500 dark:text-slate-400">
            ${distanceBadge(store)}
            <div class="flex items-center gap-1.5 truncate">
              <i data-lucide="map-pin" class="w-3.5 h-3.5 text-slate-400 shrink-0"></i>
              <span>${escapeHtml(store.locality || '')} ${escapeHtml(store.street_address || '')}</span>
            </div>
            <div class="flex items-center gap-1.5 truncate">
              <i data-lucide="utensils-crossed" class="w-3.5 h-3.5 text-slate-400 shrink-0"></i>
              <span>${escapeHtml(store.cuisines || '特色餐飲')}</span>
            </div>
            <div class="flex items-center gap-1.5">
              <i data-lucide="calendar-days" class="w-3.5 h-3.5 text-slate-400 shrink-0"></i>
              <span>首次發現日期：<strong class="font-semibold text-slate-700 dark:text-slate-200">${escapeHtml(formatListingDate(store.first_seen))}</strong></span>
            </div>
          </div>
        </div>

        <div class="pt-4 mt-3 border-t border-slate-100 dark:border-slate-800 flex items-center justify-between">
          <span class="text-xs font-medium text-slate-600 dark:text-slate-300">
            ${store.total_menu_items == null ? '菜單品項待查詢' : `菜單共 <strong>${store.total_menu_items}</strong> 道菜品`}
          </span>

          <a href="${escapeHtml(safeOrderUrl(store.order_action_url || store.store_url || '#'))}" target="_blank" rel="noopener noreferrer" data-action="order" data-args="${escapeHtml(JSON.stringify([store.order_action_url || store.store_url || '', '', store.store_name]))}" class="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-xl text-xs font-semibold bg-emerald-50 text-emerald-700 hover:bg-emerald-100 dark:bg-emerald-950 dark:text-emerald-300 dark:hover:bg-emerald-900 transition-colors">
            <span>瀏覽店家</span>
            <i data-lucide="arrow-up-right" class="w-3.5 h-3.5"></i>
          </a>
        </div>
      </div>
    `;
  }).join('');

  renderPaginationComponent({
    containerId: 'new-stores-pagination',
    currentPage: page,
    totalPages: totalPages,
    totalItems: unknownTotal ? null : total,
    hasNextPage: APP_STATE.storesHasNext || false,
    pageSize: PAGE_SIZE,
    onPageChange: 'changeStoresPage'
  });

  lucide.createIcons();
}

// -----------------------------------------------------------------------------
// 5. TAB 3: 老店新菜推薦 (Tab 3) (每頁 50 筆)
// -----------------------------------------------------------------------------
async function fetchNewProducts(page = 1) {
  const requestId = ++newProductsSearchSequence;
  APP_STATE.productsPage = page;
  const { productSearch, productSort } = APP_STATE.filters;
  let items = [];
  let fetchedRemote = false;
  if (APP_STATE.fastMode) {
    try {
      const client=await getPackedTursoClient();
      const result=await client.searchProductsPage({kind:'newProducts',page,keyword:productSearch.trim(),sort:productSort,location:APP_STATE.locationFilter});
      if (requestId !== newProductsSearchSequence) return;
      APP_STATE.filteredProducts=result.rows;
      APP_STATE.productsTotal=result.total;
      APP_STATE.productsHasNext=result.hasNext;
      renderNewProducts();
      return true;
    } catch(err) {if(requestId===newProductsSearchSequence)return showDatabaseUnavailable(err,'new-products-grid');return;}
  }

  if (window.UBER_RADAR_CONFIG?.ENABLE_TURSO) {
    try {
      const client = await getPackedTursoClient();
      const remote = await client.searchPacked({
        keyword: productSearch.trim(),
        newOnly: true,
        location: APP_STATE.locationFilter,
        limit: 50000
      });
      if (remote && Array.isArray(remote)) {
        items = remote;
        fetchedRemote = true;
      }
    } catch (err) {
      if (requestId !== newProductsSearchSequence) return;
      return showDatabaseUnavailable(err, 'new-products-grid');
    }
  }

  if (requestId !== newProductsSearchSequence) return;
  if (!fetchedRemote) {
    items = applyLocationFilter(APP_STATE.newProducts || []);
  }

  if (productSearch) items = items.filter(p => matchesProductKeyword(p, productSearch));

  sortProductRows(items, productSort, 'newProducts');
  APP_STATE.filteredProducts = items;
  renderNewProducts();
}

function changeProductsPage(page) {
  fetchNewProducts(page);
  smoothScrollToTab('tab-products');
}

function renderNewProducts() {
  const container = document.getElementById('new-products-grid');
  const emptyView = document.getElementById('new-products-empty');
  const items = APP_STATE.filteredProducts || [];
  const page = APP_STATE.productsPage || 1;
  const unknownTotal = APP_STATE.fastMode && APP_STATE.productsTotal == null;
  const total = APP_STATE.fastMode ? (APP_STATE.productsTotal ?? items.length) : items.length;
  const totalPages = unknownTotal ? page+(APP_STATE.productsHasNext?1:0) : (Math.ceil(total / PAGE_SIZE) || 1);

  const counterEl = document.getElementById('new-products-counter');
  if (counterEl) {
    counterEl.textContent = unknownTotal ? `至少 ${((page-1)*PAGE_SIZE+items.length).toLocaleString()} 道新品` : `${total.toLocaleString()} 道新品`;
  }

  if (total === 0) {
    container.innerHTML = '';
    emptyView.classList.remove('hidden');
    renderPaginationComponent({
      containerId: 'new-products-pagination',
      currentPage: 1,
      totalPages: 0,
      totalItems: 0,
      pageSize: PAGE_SIZE,
      onPageChange: 'changeProductsPage'
    });
    return;
  }

  emptyView.classList.add('hidden');
  const offset = (page - 1) * PAGE_SIZE;
  const pageItems = APP_STATE.fastMode ? items : items.slice(offset, offset + PAGE_SIZE);

  container.innerHTML = pageItems.map(prod => {
    const promoInfo = productPromo(prod);
    const hasPromo = promoInfo.isPromo;
    const hasQtyPromo = promoInfo.totalQty > 1;
    const unitPrice = promoInfo.displayPrice;
    const displayUnitPrice = Math.round(unitPrice);
    const discountLabel = promoInfo.discountText ? `折合 ${promoInfo.discountText}` : '';

    return `
      <div class="radar-card bg-white dark:bg-slate-900 rounded-2xl p-5 border border-blue-100 dark:border-blue-950/60 shadow-sm flex flex-col justify-between group">
        <div>
          <div class="flex items-center justify-between gap-2 mb-2">
            <div class="flex items-center gap-1.5 flex-wrap">
              ${hasPromo ? `
                <span class="inline-flex items-center gap-0.5 text-[11px] font-bold px-1.5 py-0.5 rounded-md bg-purple-50 text-purple-700 dark:bg-purple-950/80 dark:text-purple-300 border border-purple-200 dark:border-purple-800">
                  <i data-lucide="gift" class="w-3 h-3"></i>${escapeHtml(prod.promo_type)}
                </span>
              ` : ''}
              ${discountLabel ? `
                <span class="inline-block text-[11px] font-bold px-1.5 py-0.5 rounded-md bg-red-50 text-red-600 dark:bg-red-950/80 dark:text-red-300 border border-red-200 dark:border-red-800">
                  ${escapeHtml(discountLabel)}
                </span>
              ` : ''}
            </div>
            <div class="flex items-baseline gap-0.5">
              <span class="text-xs font-mono font-bold text-slate-900 dark:text-white bg-slate-100 dark:bg-slate-800 px-2 py-0.5 rounded-md">
                ${window.UBER_DATA_CONTRACT.money(unitPrice)}
              </span>
              ${hasQtyPromo ? `<span class="text-[10px] text-slate-400">/件</span>` : ''}
            </div>
          </div>

          <h4 class="text-base font-bold text-slate-900 dark:text-white group-hover:text-blue-600 dark:group-hover:text-blue-400 transition-colors">
            ${escapeHtml(prod.product_name)}
          </h4>

          <div class="mt-1 flex items-center justify-between gap-1 text-xs text-slate-500 dark:text-slate-400">
            <div class="flex items-center gap-1 truncate">
              <i data-lucide="store" class="w-3.5 h-3.5 shrink-0"></i>
              <span class="truncate">${escapeHtml(prod.store_name)}</span>
            </div>
            ${distanceBadge(prod)}
          </div>

          <div class="mt-2 flex items-center gap-1.5 text-xs text-slate-500 dark:text-slate-400">
            <i data-lucide="calendar-days" class="w-3.5 h-3.5 shrink-0"></i>
            <span>上架發現日期：<strong class="font-semibold text-slate-700 dark:text-slate-200">${escapeHtml(formatListingDate(prod.listing_started_at || prod.first_seen))}</strong></span>
          </div>
          <div class="mt-1 text-xs text-slate-500 dark:text-slate-400">店家首次發現日期：<strong>${escapeHtml(formatListingDate(prod.store_first_seen))}</strong></div>

          ${prod.description ? `<p class="text-xs text-slate-500 dark:text-slate-400 line-clamp-2 mt-2">${escapeHtml(prod.description)}</p>` : ''}
        </div>

        <div class="pt-3 mt-3 border-t border-slate-100 dark:border-slate-800 flex items-center justify-end">
          <a href="${escapeHtml(safeOrderUrl(prod.order_action_url || '#'))}" target="_blank" rel="noopener noreferrer" data-action="order" data-args="${escapeHtml(JSON.stringify([prod.order_action_url || '', prod.product_name, prod.store_name]))}" class="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-xl text-xs font-semibold bg-blue-600 hover:bg-blue-700 text-white shadow-md shadow-blue-600/20 transition-all active:scale-95">
            <span>前往點餐</span>
            <i data-lucide="external-link" class="w-3.5 h-3.5"></i>
          </a>
        </div>
      </div>
    `;
  }).join('');

  renderPaginationComponent({
    containerId: 'new-products-pagination',
    currentPage: page,
    totalPages: totalPages,
    totalItems: unknownTotal ? null : total,
    hasNextPage: APP_STATE.productsHasNext || false,
    pageSize: PAGE_SIZE,
    onPageChange: 'changeProductsPage'
  });

  lucide.createIcons();
}

// -----------------------------------------------------------------------------
// 促銷計算與台灣用語折數工具
// -----------------------------------------------------------------------------
function formatTaiwanDiscount(ratio) {
  if (ratio <= 0 || ratio >= 1 || isNaN(ratio)) return '';
  const pct = Math.round(ratio * 100);
  if (pct % 10 === 0) {
    return `${pct / 10}折`;
  }
  return `${pct}折`;
}

function productPromo(row) {
  const p = window.UBER_DATA_CONTRACT.product(row);
  const verified = p.price_evidence_status === 'VERIFIED_MENU';
  const discount = verified ? Number(p.verified_discount_pct || 0) : 0;
  const eff = verified && Number(p.effective_price) > 0 ? Number(p.effective_price) : null;
  return {
    effPrice: eff,
    // Listings always show an observed menu price when available; verification is only for promotions.
    displayPrice: eff ?? p.price,
    totalQty: verified ? Number(p.quantity || 1) : 1,
    buyQty: null, freeQty: null,
    isPromo: verified && discount > 0,
    discountText: discount > 0 ? `折扣率 ${discount.toFixed(2)}%` : '',
    rawPrice: p.price,
  };
}

// -----------------------------------------------------------------------------
function isPlatformPromotion(p) {
  return p.price_evidence_status === 'VERIFIED_MENU'
    && Number(p.verified_discount_pct) > 0
    && (/^買[0-9]+送[0-9]+$/.test(String(p.promo_type || ''))
      || p.promo_type === '直接折價');
}
function isVerifiedPriceDeal(p) {
  return p.price_evidence_status === 'VERIFIED_MENU'
    && (p.is_price_drop === true || p.is_price_drop === 1);
}
function isAnyPromotion(p) { return isPlatformPromotion(p) || isVerifiedPriceDeal(p); }
function displayUnitPrice(p) {
  return p.price_evidence_status === 'VERIFIED_MENU'
    ? Number(p.effective_price || p.eff_price || 0) : 0;
}
function productIdentity(p) { return `${p.store_uuid || p.store_id}\u001f${p.product_uuid || p.product_id}`; }
function matchesProductKeyword(item, query) {
  const haystack = [item.product_name, item.store_name, item.category_name]
    .map(value => String(value || '').normalize('NFKC').toLocaleLowerCase()).join(' ');
  return String(query || '').trim().normalize('NFKC').toLocaleLowerCase()
    .split(/\s+/).filter(Boolean).every(token => haystack.includes(token));
}

// 6. TAB 4: 折扣活動專區 (Promotions) (每頁 50 筆)
// -----------------------------------------------------------------------------
async function fetchPromotions(page = 1) {
  const requestId = ++promotionsRequestSequence;
  const counter = document.getElementById('promos-counter');
  if (counter) { counter.textContent = '載入中...'; counter.dataset.filterReady = 'false'; }
  APP_STATE.promosPage = page;
  const { promoSearch, promoType, promoSort } = APP_STATE.filters;
  let items = [];
  let fetchedRemote = false;
  if (APP_STATE.fastMode) {
    try {
      const client=await getPackedTursoClient();
      const result=await client.searchProductsPage({kind:'promos',page,keyword:promoSearch.trim(),promoType,sort:promoSort,location:APP_STATE.locationFilter});
      if (requestId !== promotionsRequestSequence) return;
      APP_STATE.filteredPromotions=result.rows;
      APP_STATE.promosTotal=result.total;
      APP_STATE.promosHasNext=result.hasNext;
      renderPromotions();
      if(counter){counter.dataset.filterReady='true';counter.dataset.filterType=promoType||'全部';}
      return true;
    } catch(err) {if(requestId===promotionsRequestSequence)return showDatabaseUnavailable(err,'promos-grid');return;}
  }

  if (window.UBER_RADAR_CONFIG?.ENABLE_TURSO) {
    try {
      const client = await getPackedTursoClient();
      const remote = await client.searchPacked({
        keyword: promoSearch.trim(),
        // The verified price-drop view must use the same discount index as the home card.
        promo: promoType !== '實質降價30',
        minDiscount: promoType === '實質降價30' ? 30 : null,
        location: APP_STATE.locationFilter,
        limit: 50000
      });
      if (remote && Array.isArray(remote)) {
        items = remote;
        fetchedRemote = true;
      }
    } catch (err) {
      if (requestId !== promotionsRequestSequence) return;
      showDatabaseUnavailable(err, 'promos-grid');
      if (counter) counter.textContent = '資料庫連線失敗';
      return false;
    }
  }

  if (requestId !== promotionsRequestSequence) return;
  if (!fetchedRemote) {
    items = applyLocationFilter(APP_STATE.promotions || []);
  }

  items = items.filter(p => p.price > 0 && isAnyPromotion(p));

  // 活動類型篩選
  if (promoType && promoType !== '全部') {
    if (promoType === '平台優惠') {
      items = items.filter(isPlatformPromotion);
    } else if (promoType === '實質降價30') {
      items = items.filter(p => isVerifiedPriceDeal(p) && Number(p.discount_pct) >= 30);
    } else if (promoType === '買一送一') {
      items = items.filter(p => isPlatformPromotion(p) && /^買[0-9]+送[0-9]+$/.test(p.promo_type));
    } else if (promoType === '半價') {
      items = []; // Removed unsupported second-item discount.
    } else if (promoType === '加1元') {
      items = []; // Removed unsupported add-a-dollar offer.
    } else if (promoType === '折') {
      items = items.filter(p => isPlatformPromotion(p) && p.promo_type === '直接折價');
    } else if (promoType === '多入') {
      items = []; // Removed unsupported multi-item package filter.
    }
  }

  // 關鍵字搜尋
  if (promoSearch) items = items.filter(p => matchesProductKeyword(p, promoSearch));

  // 排序
  sortProductRows(items, promoSort, 'promos');

  if (requestId !== promotionsRequestSequence) return;
  APP_STATE.filteredPromotions = items;
  renderPromotions();
  if (counter) { counter.dataset.filterReady = 'true'; counter.dataset.filterType = promoType || '全部'; }
}

function changePromosPage(page) {
  fetchPromotions(page);
  smoothScrollToTab('tab-promos');
}

function renderPromotions() {
  const container = document.getElementById('promos-grid');
  const emptyView = document.getElementById('promos-empty');
  const items = APP_STATE.filteredPromotions || [];
  const page = APP_STATE.promosPage || 1;
  const unknownTotal = APP_STATE.fastMode && APP_STATE.promosTotal == null;
  const total = APP_STATE.fastMode ? (APP_STATE.promosTotal ?? items.length) : items.length;
  const totalPages = unknownTotal ? page+(APP_STATE.promosHasNext?1:0) : (Math.ceil(total / PAGE_SIZE) || 1);

  const counterEl = document.getElementById('promos-counter');
  if (counterEl) {
    counterEl.textContent = unknownTotal ? `至少 ${((page-1)*PAGE_SIZE+items.length).toLocaleString()} 筆特惠` : `${total.toLocaleString()} 筆特惠`;
  }

  if (total === 0) {
    container.innerHTML = '';
    emptyView.classList.remove('hidden');
    renderPaginationComponent({
      containerId: 'promos-pagination',
      currentPage: 1,
      totalPages: 0,
      totalItems: 0,
      pageSize: PAGE_SIZE,
      onPageChange: 'changePromosPage'
    });
    return;
  }

  emptyView.classList.add('hidden');
  const offset = (page - 1) * PAGE_SIZE;
  const pageItems = APP_STATE.fastMode ? items : items.slice(offset, offset + PAGE_SIZE);

  container.innerHTML = pageItems.map(p => {
    const promoInfo = productPromo(p);
    const eff = promoInfo.effPrice;
    const discountLabel = promoInfo.totalQty > 1 && promoInfo.discountText ? `折合 ${promoInfo.discountText}` : '';
    const multiUnit = promoInfo.totalQty > 1;
    
    return `
      <div class="radar-card bg-white dark:bg-slate-900 rounded-2xl p-5 border border-purple-100 dark:border-purple-950/60 shadow-sm flex flex-col justify-between group">
        <div>
          <div class="flex items-center justify-between gap-2 mb-2">
            <span class="inline-flex items-center gap-1 px-2.5 py-0.5 rounded-full text-xs font-bold text-white badge-promo">
              <i data-lucide="gift" class="w-3 h-3"></i>
              ${escapeHtml(isPlatformPromotion(p) ? (p.promo_type && p.promo_type !== '無' ? p.promo_type : '多件優惠') : `FoodRadar 實質降價 ${Number(p.discount_pct).toFixed(1)}%`)}
            </span>
            ${isVerifiedPriceDeal(p) && isPlatformPromotion(p) ? `<span class="text-[11px] font-bold text-rose-600">另有實質降價 ${Number(p.discount_pct).toFixed(1)}%</span>` : ''}
          </div>

          <div class="flex items-center justify-between gap-1 mb-1">
            <h3 class="text-sm font-semibold text-slate-600 dark:text-slate-400 flex items-center gap-1 truncate">
              <i data-lucide="store" class="w-3.5 h-3.5 text-slate-400 shrink-0"></i>
              <span class="truncate">${escapeHtml(p.store_name)}</span>
            </h3>
            ${distanceBadge(p)}
          </div>

          <div class="flex items-center gap-3">
            <h4 class="text-base font-bold text-slate-900 dark:text-white group-hover:text-purple-600 dark:group-hover:text-purple-400 transition-colors line-clamp-2">
              ${escapeHtml(p.product_name)}
            </h4>
          </div>
          ${p.cart_promo_label ? `<p class="mt-1 text-[11px] text-slate-500 dark:text-slate-400">另有滿額活動：${escapeHtml(p.cart_promo_label)}（不計入單品折扣）</p>` : ''}
        </div>

        <div class="pt-3 mt-3 border-t border-slate-100 dark:border-slate-800">
          <div class="flex items-baseline justify-between mb-3">
            <div>
              <div class="text-xs text-slate-400">平台售價 ${window.UBER_DATA_CONTRACT.money(p.price)}${multiUnit ? `（活動共 ${promoInfo.totalQty} 件）` : ''}</div>
              ${p.display_original_price > p.price ? `<div class="text-xs text-slate-500">平台刪除線參考價 <s>${window.UBER_DATA_CONTRACT.money(p.display_original_price)}</s>（非七日歷史價）</div>` : ''}
              <div class="text-xl font-black text-purple-600 dark:text-purple-400 font-mono">
                ${multiUnit ? '平均單件成本' : '優惠售價'} ${window.UBER_DATA_CONTRACT.money(multiUnit ? eff : p.price)}
              </div>
            </div>
            ${discountLabel ? `
              <span class="text-xs font-bold px-2.5 py-1 rounded-lg bg-purple-50 text-purple-700 dark:bg-purple-950 dark:text-purple-300 border border-purple-200 dark:border-purple-800">
                ${escapeHtml(discountLabel)}
              </span>
            ` : ''}
          </div>

          <a href="${escapeHtml(safeOrderUrl(p.order_action_url || '#'))}" target="_blank" rel="noopener noreferrer" data-action="order" data-args="${escapeHtml(JSON.stringify([p.order_action_url || '', p.product_name, p.store_name]))}" class="w-full py-2 rounded-xl text-xs font-semibold bg-purple-600 hover:bg-purple-700 text-white shadow-md shadow-purple-600/20 transition-all flex items-center justify-center gap-1.5 active:scale-95">
            <span>前往搶購</span>
            <i data-lucide="external-link" class="w-3.5 h-3.5"></i>
          </a>
        </div>
      </div>
    `;
  }).join('');

  renderPaginationComponent({
    containerId: 'promos-pagination',
    currentPage: page,
    totalPages: totalPages,
    totalItems: unknownTotal ? null : total,
    hasNextPage: APP_STATE.promosHasNext || false,
    pageSize: PAGE_SIZE,
    onPageChange: 'changePromosPage'
  });

  lucide.createIcons();
}

// -----------------------------------------------------------------------------
// 7. TAB 5: 全庫商品即時檢索 (DuckDB-WASM 百萬大數據湖倉 + 本地記憶體即打即搜)
// -----------------------------------------------------------------------------
let globalSearchController;
let globalSearchSequence = 0;

const BRAND_SYNONYMS = {
  'cost': ['costco', '好市多', 'cost'],
  'costco': ['costco', '好市多'],
  '好市多': ['costco', '好市多'],
  'cosico': ['costco', '好市多', 'cosico'],
  'mcdonald': ['mcdonald', '麥當勞'],
  'mcdonalds': ['mcdonald', '麥當勞'],
  '麥當勞': ['mcdonald', '麥當勞'],
  'kfc': ['kfc', '肯德基'],
  '肯德基': ['kfc', '肯德基'],
  'starbucks': ['starbucks', '星巴克'],
  '星巴克': ['starbucks', '星巴克'],
  '50嵐': ['50嵐', '五十嵐', '50lan'],
  '五十嵐': ['50嵐', '五十嵐', '50lan'],
  '50lan': ['50嵐', '五十嵐', '50lan'],
  '全聯': ['全聯', 'pxmart'],
  'pxmart': ['全聯', 'pxmart'],
  '家樂福': ['家樂福', 'carrefour'],
  'carrefour': ['家樂福', 'carrefour'],
  'subway': ['subway', '潛艇堡'],
  '摩斯': ['摩斯', 'mos burger', 'mos漢堡', 'mos'],
  'mos': ['摩斯', 'mos burger', 'mos漢堡', 'mos'],
  '漢堡王': ['漢堡王', 'burger king'],
  'burger': ['漢堡王', 'burger king', '漢堡'],
  '必勝客': ['必勝客', 'pizza hut', 'pizzahut'],
  'pizza': ['必勝客', '達美樂', '披薩', '比薩'],
  '達美樂': ['達美樂', 'dominos'],
  'dominos': ['達美樂', 'dominos']
};

function buildKeywordSqlCondition(rawSearch) {
  if (!rawSearch) return '';
  const tokens = rawSearch.toLowerCase().split(/\s+/).filter(Boolean);
  if (tokens.length === 0) return '';

  const tokenClauses = tokens.map(token => {
    const syns = BRAND_SYNONYMS[token] || [token];
    const subClauses = syns.map(s => {
      const safe = s.replace(/'/g, "''");
      return `(product_name ILIKE '%${safe}%' OR store_name ILIKE '%${safe}%' OR category_name ILIKE '%${safe}%')`;
    });
    return subClauses.length === 1 ? subClauses[0] : `(${subClauses.join(' OR ')})`;
  });

  return tokenClauses.join(' AND ');
}

const CITY_DISTRICT_MAP = {
  '台北市': ['台北', '臺北', '大安', '信義', '中正', '中山', '松山', '萬華', '文山', '大同', '南港', '內湖', '士林', '北投'],
  '新北市': ['新北', '板橋', '三重', '中和', '永和', '新莊', '新店', '土城', '蘆洲', '樹林', '汐止', '鶯歌', '三峽', '淡水', '瑞芳', '五股', '泰山', '林口', '深坑', '八里'],
  '桃園市': ['桃園', '中壢', '平鎮', '八德', '楊梅', '蘆竹', '大溪', '龜山', '大園', '觀音', '新屋', '龍潭'],
  '台中市': ['台中', '臺中', '南屯', '西屯', '北屯', '豐原', '大里', '太平', '沙鹿', '清水', '大甲', '烏日', '霧峰', '潭子', '大雅', '后里', '神岡', '大肚', '龍井'],
  '台南市': ['台南', '臺南', '永康', '安南', '安平', '新營', '善化', '麻豆', '佳里', '新化', '歸仁', '仁德'],
  '高雄市': ['高雄', '新興', '前金', '苓雅', '鹽埕', '鼓山', '旗津', '前鎮', '三民', '楠梓', '小港', '左營', '仁武', '大社', '岡山', '鳳山', '大寮', '鳥松'],
  '新竹市': ['新竹', '竹北', '竹東', '新埔', '湖口', '新豐', '芎林', '香山'],
  '彰化縣': ['彰化', '員林', '和美', '鹿港', '溪湖', '二林', '田中', '北斗', '花壇', '大村'],
  '基隆市': ['基隆', '仁愛', '七堵', '安樂'],
  '宜蘭縣': ['宜蘭', '羅東', '蘇澳', '頭城', '礁溪', '冬山'],
  '花蓮縣': ['花蓮', '吉安', '新城', '壽豐', '玉里'],
  '屏東縣': ['屏東', '潮州', '東港', '恆春', '萬丹', '內埔'],
  '苗栗縣': ['苗栗', '竹南', '頭份', '後龍', '苑裡', '通霄'],
  '雲林縣': ['雲林', '斗六', '斗南', '虎尾', '西螺', '北港', '麥寮'],
  '嘉義市': ['嘉義', '太保', '朴子', '民雄', '水上', '中埔'],
  '南投縣': ['南投', '埔里', '草屯', '竹山'],
  '台東縣': ['台東', '臺東', '成功', '關山', '卑南'],
  '澎湖縣': ['澎湖', '金門', '連江', '馬公']
};

function buildCitySqlCondition(cityFilter) {
  if (!cityFilter || cityFilter === '全部') return '';
  const dists = CITY_DISTRICT_MAP[cityFilter];
  if (dists && dists.length > 0) {
    const likeClauses = dists.map(d => {
      const safe = d.replace(/'/g, "''");
      return `(city LIKE '%${safe}%' OR locality LIKE '%${safe}%' OR street_address LIKE '%${safe}%' OR store_name LIKE '%${safe}%')`;
    });
    return `(${likeClauses.join(' OR ')})`;
  }
  const safe = cityFilter.replace(/'/g, "''");
  return `(city ILIKE '%${safe}%' OR locality ILIKE '%${safe}%' OR street_address ILIKE '%${safe}%' OR store_name ILIKE '%${safe}%')`;
}

function matchCityInMemory(item, cityFilter) {
  if (!cityFilter || cityFilter === '全部') return true;
  const dists = CITY_DISTRICT_MAP[cityFilter];
  const full = `${item.city || ''} ${item.locality || ''} ${item.street_address || ''} ${item.store_name || ''}`.toLowerCase();
  if (dists) {
    return dists.some(d => full.includes(d.toLowerCase()));
  }
  return full.includes(cityFilter.toLowerCase());
}

function convertArrowTableToObjects(table) {
  if (!table) return [];
  const fields = table.schema ? table.schema.fields.map(f => f.name) : [];
  const rows = [];
  const numRows = table.numRows || 0;

  if (numRows > 0 && fields.length > 0) {
    try {
      const columns = {};
      for (const f of fields) {
        columns[f] = table.getChild(f);
      }
      for (let i = 0; i < numRows; i++) {
        const row = {};
        for (const f of fields) {
          let v = columns[f] ? columns[f].get(i) : null;
          if (typeof v === 'bigint') {
            v = Number(v);
          }
          row[f] = v;
        }
        rows.push(row);
      }
      return rows;
    } catch (e) {
      console.warn('Arrow fast column extract fallback:', e);
    }
  }

  try {
    return table.toArray().map(r => {
      const obj = typeof r.toJSON === 'function' ? r.toJSON() : Object.fromEntries(Object.entries(r));
      const clean = {};
      for (const [k, v] of Object.entries(obj)) {
        clean[k] = typeof v === 'bigint' ? Number(v) : v;
      }
      return clean;
    });
  } catch (e) {
    console.error('Arrow table conversion fallback error:', e);
    return [];
  }
}

const CITY_PARTITION_MAP = {
  '台北市': 'catalog_taipei.parquet',
  '新北市': 'catalog_newtaipei.parquet',
  '桃園市': 'catalog_taoyuan.parquet',
  '台中市': 'catalog_taichung.parquet',
  '台南市': 'catalog_tainan.parquet',
  '高雄市': 'catalog_kaohsiung.parquet',
  '新竹市': 'catalog_hsinchu.parquet',
  '彰化縣': 'catalog_other.parquet',
  '基隆市': 'catalog_other.parquet',
  '宜蘭縣': 'catalog_other.parquet',
  '花蓮縣': 'catalog_other.parquet',
  '屏東縣': 'catalog_other.parquet',
  '苗栗縣': 'catalog_other.parquet',
  '雲林縣': 'catalog_other.parquet',
  '嘉義市': 'catalog_other.parquet',
  '南投縣': 'catalog_other.parquet',
  '台東縣': 'catalog_other.parquet',
  '澎湖縣': 'catalog_other.parquet'
};

function executeInMemoryGlobalSearch(page = 1) {
  const sortMode = APP_STATE.filters.globalSort || 'rating_desc';
  const rawSearch = (APP_STATE.filters.globalSearch || '').trim();
  const cityFilter = APP_STATE.filters.globalCity || '全部';
  const limit = PAGE_SIZE;

  // 1. 取得品庫快照資料集 (20,000+ 筆)
  let items = APP_STATE.allProducts && APP_STATE.allProducts.length > 0 
    ? [...APP_STATE.allProducts] 
    : [...(APP_STATE.rawDiscounts || []), ...(APP_STATE.newProducts || []), ...(APP_STATE.promotions || [])];
  items = applyLocationFilter(items).map(window.UBER_DATA_CONTRACT.product).filter(p => p.valid_price);

  // 2. 關鍵字多語意與品牌同義字比對
  if (rawSearch) {
    const tokens = rawSearch.toLowerCase().split(/\s+/).filter(Boolean);
    items = items.filter(p => {
      const pName = (p.product_name || '').toLowerCase();
      const sName = (p.store_name || '').toLowerCase();
      const cName = (p.category_name || '').toLowerCase();
      const fullText = `${pName} ${sName} ${cName}`;

      return tokens.every(token => {
        const syns = BRAND_SYNONYMS[token] || [token];
        return syns.some(s => fullText.includes(s.toLowerCase()));
      });
    });
  }

  // 3. 縣市分區比對
  if (cityFilter && cityFilter !== '全部') {
    items = items.filter(p => matchCityInMemory(p, cityFilter));
  }

  // 4. 促銷活動過濾
  if (sortMode === 'promo_only') {
    items = items.filter(isAnyPromotion);
  }

  // 5. 排序演算法
  sortProductRows(items, sortMode, 'global');

  const total = items.length;
  const offset = (page - 1) * limit;
  const pageRows = items.slice(offset, offset + limit);
  const totalPages = Math.ceil(total / limit) || 1;

  APP_STATE.globalProducts = pageRows;
  APP_STATE.globalHasNext = page < totalPages || Boolean(APP_STATE.globalResultLimit);
  APP_STATE.globalTotalPages = APP_STATE.globalResultLimit ? Math.max(totalPages, page + 1) : totalPages;
  APP_STATE.globalTotalItems = total;

  renderGlobalProducts();
}

async function fetchGlobalProducts(page = 1) {
  globalSearchController?.abort();
  const controller = new AbortController();
  globalSearchController = controller;
  const sequence = ++globalSearchSequence;

  APP_STATE.globalPage = page;
  const sortMode = APP_STATE.filters.globalSort || 'rating_desc';
  const rawSearch = (APP_STATE.filters.globalSearch || '').trim();
  const cityFilter = APP_STATE.filters.globalCity || '全部';
  const geo = buildLocationSql('s');
  const limit = PAGE_SIZE;
  const offset = (page - 1) * limit;
  if (APP_STATE.fastMode) {
    try {
      const client=await getPackedTursoClient();
      renderGlobalLoadingState(rawSearch || cityFilter);
      const updateExactCount=total=>{
        if(sequence!==globalSearchSequence || APP_STATE.globalPage!==page)return;
        APP_STATE.globalTotalItems=total;
        APP_STATE.globalTotalPages=Math.max(1,Math.ceil(total/PAGE_SIZE));
        APP_STATE.globalHasNext=page*PAGE_SIZE<total;
        renderPaginationComponent({
          containerId:'global-pagination',currentPage:page,
          totalPages:APP_STATE.globalTotalPages,totalItems:total,
          pageSize:PAGE_SIZE,hasNextPage:APP_STATE.globalHasNext,
          onPageChange:'changeGlobalPage'
        });
      };
      const response=await client.searchProductsPage({kind:'global',page,
        keyword:rawSearch,city:cityFilter,sort:sortMode,location:APP_STATE.locationFilter,
        onCount:updateExactCount,shouldCount:()=>sequence===globalSearchSequence});
      if (sequence!==globalSearchSequence)return;
      APP_STATE.globalProducts=response.rows;
      APP_STATE.globalTotalItems=response.total;
      APP_STATE.globalTotalPages=response.total===null ? page+(response.hasNext ? 1 : 0) : Math.max(1,Math.ceil(response.total/PAGE_SIZE));
      APP_STATE.globalHasNext=response.hasNext ?? (page*PAGE_SIZE<response.total);
      APP_STATE.globalResultLimit=null;
      renderGlobalProducts();
      return true;
    }catch(err){if(sequence===globalSearchSequence)return showDatabaseUnavailable(err,'global-products-grid');return;}
  }

  // 無篩選的首屏不需要掃描 250 萬筆 Parquet。這類查詢會佔住唯一的
  // DuckDB connection，令緊接著輸入的關鍵字查詢只能排隊，看起來像搜尋失效。
  // 本地快照已有足夠的預設瀏覽資料；真正有搜尋/縣市條件時才進湖倉。
  const requiresLakehouseQuery = window.UBER_RADAR_CONFIG?.ENABLE_TURSO || Boolean(rawSearch) || (cityFilter && cityFilter !== '全部') || APP_STATE.locationFilter.enabled;
  if (!requiresLakehouseQuery) {
    executeInMemoryGlobalSearch(page);
    return;
  }

  // 1. Packed Turso inverted index + bundle reader.
  if (window.UBER_RADAR_CONFIG && window.UBER_RADAR_CONFIG.ENABLE_TURSO) {
    try {
      const client = await getPackedTursoClient();
      renderGlobalLoadingState(rawSearch || cityFilter);
      // Fetch the entire eligible set before sorting or counting. Packed single-point search has no truncation.
      const requestLimit = 50000;
      const rows = await client.searchPacked({
        keyword: rawSearch,
        city: cityFilter && cityFilter !== '全部' ? cityFilter : '',
        // Product-wide filter is applied after all product records are loaded to avoid different promotion definitions.
        promo: false,
        location: APP_STATE.locationFilter,
        limit: requestLimit
      });
      if (sequence === globalSearchSequence) {
        APP_STATE.globalResultLimit = window.UBER_RADAR_CONFIG?.SINGLE_POINT ? null : (rows.length >= requestLimit ? requestLimit : null);
        APP_STATE.allProducts = rows;
        executeInMemoryGlobalSearch(page);
        return;
      }
    } catch (err) {
      if (sequence !== globalSearchSequence) return;
      return showDatabaseUnavailable(err, 'global-products-grid');
    }
  }

  if (sequence !== globalSearchSequence) return;
  return showDatabaseUnavailable(new Error('Database query unavailable'), 'global-products-grid');
}

function renderGlobalLoadingState(rawSearch) {
  const container = document.getElementById('global-products-grid');
  if (!container) return;
  container.style.opacity = '0.5';
  container.innerHTML = `
    <div class="col-span-1 md:col-span-2 lg:col-span-3 py-16 text-center">
      <div class="w-10 h-10 rounded-full border-4 border-emerald-100 border-t-emerald-500 animate-spin mx-auto mb-3"></div>
      <h3 class="text-base font-bold text-slate-800 dark:text-slate-200">正在搜尋完整商品庫</h3>
      <p class="text-xs text-slate-500 dark:text-slate-400 mt-1">搜尋「${escapeHtml(rawSearch)}」中，找到結果後會立即更新</p>
    </div>
  `;
  const pagination = document.getElementById('global-pagination');
  if (pagination) pagination.innerHTML = '';
}

function renderGlobalProducts() {
  const container = document.getElementById('global-products-grid');
  const items = APP_STATE.globalProducts;
  const page = APP_STATE.globalPage || 1;
  const totalPages = APP_STATE.globalTotalPages || 1;
  const totalItems = APP_STATE.globalTotalItems ?? null;
  const hasNextPage = APP_STATE.globalHasNext || false;

  if (container) {
    container.style.opacity = '1';
  }

  if (!items || items.length === 0) {
    let emptyHint = '請嘗試縮短關鍵字、切換縣市為「全台灣」或選擇不同排序條件';
    if (APP_STATE.locationFilter.enabled) {
      emptyHint = `目前鎖定座標周圍 ${APP_STATE.locationFilter.radiusKm} KM 內查無相符商品，請嘗試將上方範圍公里數調大，或點選「顯示全台」。`;
    }

    container.innerHTML = `
      <div class="col-span-1 md:col-span-2 lg:col-span-3 py-16 text-center">
        <div class="w-16 h-16 rounded-full bg-slate-100 dark:bg-slate-800 flex items-center justify-center text-slate-400 mx-auto mb-3">
          <i data-lucide="search-x" class="w-8 h-8"></i>
        </div>
        <h3 class="text-base font-bold text-slate-800 dark:text-slate-200">查無相符商品</h3>
        <p class="text-xs text-slate-500 dark:text-slate-400 mt-1">${emptyHint}</p>
      </div>
    `;
    renderPaginationComponent({
      containerId: 'global-pagination',
      currentPage: 1,
      totalPages: 0,
      totalItems: 0,
      pageSize: PAGE_SIZE,
      hasNextPage: false,
      onPageChange: 'changeGlobalPage'
    });
    lucide.createIcons();
    return;
  }

  container.innerHTML = (APP_STATE.globalResultLimit ? '<p class="col-span-full text-xs text-slate-500">目前依已載入結果排序；繼續翻頁載入更多。筆數為已載入範圍。</p>' : '') + items.map(p => {
    const promoInfo = productPromo(p);
    const hasPromo = promoInfo.isPromo;
    const hasQtyPromo = promoInfo.totalQty > 1;
    const unitPrice = promoInfo.displayPrice;
    const displayUnitPrice = Math.round(unitPrice);
    const discountLabel = promoInfo.discountText ? `折合 ${promoInfo.discountText}` : '';
    const ratingHtml = p.rating_value 
      ? `<span class="inline-flex items-center gap-0.5 text-xs text-amber-500 font-bold"><i data-lucide="star" class="w-3 h-3 fill-amber-400"></i>${p.rating_value}</span>`
      : '';

    return `
      <div class="radar-card bg-white dark:bg-slate-900 rounded-2xl p-4 border border-slate-200 dark:border-slate-800 shadow-sm flex flex-col justify-between group">
        <div>
          <div class="flex items-center justify-between text-xs text-slate-500 dark:text-slate-400 mb-1.5 gap-2">
            <div class="flex items-center gap-1.5 truncate min-w-0 flex-1" title="${escapeHtml(p.store_name)}">
              <i data-lucide="store" class="w-3.5 h-3.5 shrink-0 text-slate-400"></i>
              <span class="truncate font-semibold text-slate-700 dark:text-slate-300">${escapeHtml(p.store_name)}</span>
              ${ratingHtml}
            </div>
            <div class="text-right shrink-0 flex items-baseline gap-0.5">
              <span class="font-bold text-slate-900 dark:text-white font-mono text-base ${hasQtyPromo ? 'text-purple-600 dark:text-purple-400' : ''}">
                ${window.UBER_DATA_CONTRACT.money(unitPrice)}
              </span>
              ${hasQtyPromo ? `<span class="text-[11px] font-semibold text-purple-600 dark:text-purple-400">/件</span>` : ''}
            </div>
          </div>

          <div class="flex items-center gap-2 mb-2">
            <h4 class="text-sm font-bold text-slate-900 dark:text-white line-clamp-2 group-hover:text-emerald-600 dark:group-hover:text-emerald-400 transition-colors" title="${escapeHtml(p.product_name)}">
              ${escapeHtml(p.product_name)}
            </h4>
          </div>
          ${p.display_original_price > p.price ? `<p class="text-[11px] text-slate-500 mb-1">平台刪除線參考價 <s>${window.UBER_DATA_CONTRACT.money(p.display_original_price)}</s>（非歷史價）</p>` : ''}
          ${p.is_sold_out === true ? '<p class="text-[11px] font-medium text-rose-600 mb-1">最近採集時售罄</p>' : p.is_available === false ? '<p class="text-[11px] font-medium text-amber-600 mb-1">最近採集時不可購買</p>' : ''}

          <div class="flex items-center gap-1.5 flex-wrap text-xs">
            ${hasPromo ? `
              <span class="inline-flex items-center gap-1 text-[11px] font-bold px-2 py-0.5 rounded-md bg-purple-50 text-purple-700 dark:bg-purple-950/80 dark:text-purple-300 border border-purple-200 dark:border-purple-800">
                <i data-lucide="gift" class="w-3 h-3"></i>${escapeHtml(p.promo_type)}
              </span>
            ` : ''}
            ${discountLabel ? `
              <span class="inline-block text-[11px] font-bold px-2 py-0.5 rounded-md bg-red-50 text-red-600 dark:bg-red-950/80 dark:text-red-300 border border-red-200 dark:border-red-800">
                ${escapeHtml(discountLabel)}
              </span>
            ` : ''}
            ${p.city ? `
              <span class="inline-block text-[11px] px-2 py-0.5 rounded-md bg-emerald-50 text-emerald-700 dark:bg-emerald-950/50 dark:text-emerald-300">
                ${escapeHtml(p.city)}
              </span>
            ` : ''}
            ${distanceBadge(p)}
            ${p.cart_promo_label ? `<span class="text-[11px] text-indigo-600 dark:text-indigo-400">另有滿額活動（不計入單品折扣）</span>` : ''}
            ${hasQtyPromo ? `
              <span class="text-[11px] text-slate-400 dark:text-slate-500 font-mono">
                (標價 ${window.UBER_DATA_CONTRACT.money(p.price)} 共 ${promoInfo.totalQty} 件)
              </span>
            ` : ''}
          </div>
        </div>

        <div class="pt-3 mt-3 border-t border-slate-100 dark:border-slate-800 flex items-center justify-between">
          <button data-action="history" data-args="${escapeHtml(JSON.stringify([String(p.store_uuid || p.store_id || ''), String(p.product_uuid || p.product_id), String(p.product_name), String(p.store_name), String(p.order_action_url || '')]))}" class="text-xs text-slate-500 hover:text-emerald-600 transition-colors flex items-center gap-1">
            <i data-lucide="line-chart" class="w-3.5 h-3.5"></i>走勢
          </button>
          <a href="${escapeHtml(safeOrderUrl(p.order_action_url || '#'))}" target="_blank" rel="noopener noreferrer" data-action="order" data-args="${escapeHtml(JSON.stringify([String(p.order_action_url || ''), String(p.product_name), String(p.store_name)]))}" class="text-xs text-emerald-600 hover:text-emerald-700 dark:text-emerald-400 font-bold flex items-center gap-1 active:scale-95 transition-transform">
            ${p.delivery_available === true ? "下單" : "查看菜單"} <i data-lucide="arrow-up-right" class="w-3.5 h-3.5"></i>
          </a>
        </div>
      </div>
    `;
  }).join('');

  renderPaginationComponent({
    containerId: 'global-pagination',
    currentPage: page,
    totalPages: totalPages,
    totalItems: totalItems,
    pageSize: PAGE_SIZE,
    hasNextPage: hasNextPage,
    onPageChange: 'changeGlobalPage'
  });

  lucide.createIcons();
}

function changeGlobalPage(page) {
  fetchGlobalProducts(page);
  smoothScrollToTab('tab-global-search');
}

// -----------------------------------------------------------------------------
// 8. 價格走勢圖彈窗 (Price Trend Modal with Chart.js & DuckDB Edge SQL)
// -----------------------------------------------------------------------------
let priceHistorySequence = 0;

async function showPriceHistoryModal(storeUuid, productId, productName, storeName, orderUrl) {
  const sequence = ++priceHistorySequence;
  const modal = document.getElementById('price-history-modal');
  document.getElementById('modal-store-name').textContent = storeName;
  document.getElementById('modal-product-name').textContent = productName;
  document.getElementById('modal-product-id').textContent = `Product ID: ${productId}`;
  
  const orderBtn = document.getElementById('modal-order-btn');
  if (orderBtn) {
    orderBtn.href = safeOrderUrl(orderUrl);
    orderBtn.onclick = (e) => openUberEatsOrder(e, orderUrl, productName, storeName);
  }

  modal.classList.remove('hidden');
  modal.classList.add('flex');

  document.getElementById('modal-history-tbody').innerHTML = '<tr><td colspan="4" class="px-3 py-4 text-center">載入價格歷史中...</td></tr>';
  if (APP_STATE.chartInstance) {
    APP_STATE.chartInstance.destroy();
    APP_STATE.chartInstance = null;
  }
  let history = [];
  let currentComparison = null;
  let currentProductLoaded = false;

  // Packed DB: events live inside the selected store bundle.
  if (window.UBER_RADAR_CONFIG && (window.UBER_RADAR_CONFIG.ENABLE_STATIC || window.UBER_RADAR_CONFIG.ENABLE_TURSO) && (storeUuid || productId)) {
    try {
      const client = await getPackedTursoClient();
      // Load the same store bundle once; concurrent lookups may duplicate cached chunks.
      const currentProduct = await client.packedCurrentProduct(storeUuid, productId);
      const events = await client.packedHistory(storeUuid, productId);
      if (currentProduct) {
        currentProductLoaded = true;
        currentComparison = currentProduct;
      }
      if (events.length) {
        history = events
          .filter(e => {
            const state = JSON.parse(e.new_state || e.old_state || '{}');
            return state.price_evidence_status === 'VERIFIED_MENU'
              && (state.menu_quote_valid === true ||
                (state.price_valid === true && (state.is_open === 1 || state.is_open === true)));
          })
          .map(e => {
            const state = JSON.parse(e.new_state || e.old_state || '{}');
            const unitOnly = state.effective_unit_only === true;
            const p = unitOnly ? null : Number(state.price || 0);
            const eff = unitOnly ? Number(state.price || 0)
              : (state.price_evidence_status === 'VERIFIED_MENU'
                  ? Number(state.effective_price || 0) : null);
            return {
              crawled_time: e.event_time,
              price: p,
              eff_price: eff,
              quantity: unitOnly ? null : Number(state.quantity || 1),
              promo_type: unitOnly ? '歷史未保存' : (state.promo_type || '無'),
              unit_only: unitOnly
            };
          })
          .filter(h => Number(h.eff_price) > 0 && (h.unit_only || h.price > 0));
      }
    } catch (err) {
      if (sequence !== priceHistorySequence) return;
      showToast('歷史資料載入失敗', '歷史資料暫時無法載入，請稍後重試。', 'alert-triangle', 5000); modal.classList.add('hidden'); modal.classList.remove('flex'); return;
    }
  }

  if (sequence !== priceHistorySequence) return;

  // Current product values also originate from Turso.
  if (history.length === 0) {
    const found = [APP_STATE.rawDiscounts, APP_STATE.promotions, APP_STATE.newProducts,
      APP_STATE.allProducts, APP_STATE.globalProducts].flat().find(x => x
        && String(x.product_uuid || x.product_id) === String(productId)
        && String(x.store_uuid || x.store_id || '') === String(storeUuid));

    if (found && found.price_evidence_status === 'VERIFIED_MENU'
        && (found.is_open === 1 || found.is_open === true) && Number(found.price || 0) > 0) {
      const eff = Number(found.effective_price || found.eff_price || 0);
      if (Number(eff) > 0) {
        history = [{
          crawled_time: found.crawled_time || (APP_STATE.stats && APP_STATE.stats.latest_batch) || '最新',
          price: Number(found.price || eff),
          quantity: Number(found.quantity || 1),
          promo_type: found.promo_type || '無',
          eff_price: Number(eff)
        }];
      }
    }
  }

  // The packed history may precede the currently verified price because
  // older versions only recorded changes. Always include the latest valid
  // product observation, even when the price has stayed flat since the
  // previous event. Future crawls persist every valid observation.
  if (currentProductLoaded && currentComparison &&
      currentComparison.is_current_menu_observation === true) {
    const at = String(currentComparison.crawled_time || '');
    const price = Number(currentComparison.price);
    const unit = Number(currentComparison.current_price);
    if (currentComparison.price_evidence_status === 'VERIFIED_MENU'
        && at && Number.isFinite(price) && price > 0 && Number.isFinite(unit) && unit > 0) {
      history.push({
        crawled_time: at,
        price,
        eff_price: unit,
        quantity: Number(currentComparison.quantity || 1),
        promo_type: currentComparison.promo_type || '無',
        unit_only: false
      });
    }
  }

  // One product and one crawl timestamp represent one price observation.
  // Guard both the table and chart even if a future event type slips through.
  const uniqueHistory = new Map();
  for (const observation of history) {
    const timestamp = String(observation.crawled_time || '');
    const prior = uniqueHistory.get(timestamp);
    if (!prior || (prior.unit_only && !observation.unit_only)) {
      uniqueHistory.set(timestamp, observation);
    }
  }
  // Prevent stale current-menu fallback from displaying expired history.
  const historyCutoff = Date.now() - 60 * 86400000;
  history = [...uniqueHistory.values()].filter(h => {
    const value = String(h.crawled_time || '');
    const at = /^\d{14}$/.test(value)
      ? Date.parse(value.slice(0,4)+'-'+value.slice(4,6)+'-'+value.slice(6,8)+'T'+value.slice(8,10)+':'+value.slice(10,12)+':'+value.slice(12,14)+'+08:00')
      : Date.parse(value);
    return Number.isFinite(at) && at >= historyCutoff;
  })
    .sort((a, b) => String(a.crawled_time).localeCompare(String(b.crawled_time)));

  const tbody = document.getElementById('modal-history-tbody');
  if (history.length > 0) {
    const rowsHtml = [...history].reverse().map(h => `
      <tr class="hover:bg-slate-50 dark:hover:bg-slate-800/50 transition-colors">
        <td class="px-3 py-2 font-mono text-slate-600 dark:text-slate-300 text-xs">${formatBatchDate(h.crawled_time)}</td>
        <td class="px-3 py-2 font-mono font-medium text-xs">${h.unit_only ? '—' : window.UBER_DATA_CONTRACT.money(h.price)}</td>
        <td class="px-3 py-2"><span class="px-2 py-0.5 rounded text-[11px] font-medium ${h.promo_type && h.promo_type !== '無' ? 'bg-purple-100 dark:bg-purple-950 text-purple-700 dark:text-purple-300' : 'bg-slate-100 dark:bg-slate-800 text-slate-600 dark:text-slate-400'}">${escapeHtml(h.promo_type || '無')}</span></td>
        <td class="px-3 py-2 text-right font-mono font-bold text-emerald-600 dark:text-emerald-400 text-xs">${window.UBER_DATA_CONTRACT.unitMoney(h.eff_price)}</td>
      </tr>
    `).join('');

    const hintHtml = history.length === 1 
      ? `<tr><td colspan="4" class="px-3 py-2 text-center text-xs text-slate-400 bg-slate-50/50 dark:bg-slate-800/30">📌 本品項首度收錄於此批次，後續每日採集將持續自動累積價格趨勢曲線</td></tr>`
      : '';

    tbody.innerHTML = rowsHtml + hintHtml;
  } else {
    tbody.innerHTML = `<tr><td colspan="4" class="px-3 py-4 text-center text-slate-400 text-xs">目前沒有可用的價格歷史</td></tr>`;
  }

  const ctx = document.getElementById('priceHistoryChart').getContext('2d');
  if (APP_STATE.chartInstance) {
    APP_STATE.chartInstance.destroy();
  }

  const isDark = document.documentElement.classList.contains('dark');
  const gridColor = isDark ? 'rgba(255, 255, 255, 0.08)' : 'rgba(0, 0, 0, 0.05)';
  const textColor = isDark ? '#94a3b8' : '#64748b';

  // 保留每次採集資料點，X 軸只顯示精簡日期；同一天兩次採集位於同一日網格區段。
  const dayKey = value => formatBatchDate(value).slice(0, 10).replaceAll('/', '-');
  const dayKeys = history.map(h => dayKey(h.crawled_time));
  const uniqueDays = [...new Set(dayKeys)];
  const labelInterval = Math.max(1, Math.ceil(uniqueDays.length / 9));
  const labels = history.map(h => h.crawled_time);
  // Preserve exact unit cost (e.g. 89 / 2 = 44.50) in chart geometry.
  // TWD text remains rounded for display, matching Uber Eats.
  const prices = history.map(h => Number(h.eff_price));

  // 在兩個日期交界的資料點中間畫淡灰色直線，形成每日區隔的網格。
  const daySeparatorPlugin = {
    id: 'foodRadarDaySeparators',
    afterDraw(chart) {
      if (history.length < 2) return;
      const { ctx, chartArea, scales } = chart;
      if (!chartArea || !scales.x) return;
      ctx.save();
      ctx.strokeStyle = isDark ? 'rgba(148,163,184,0.22)' : 'rgba(100,116,139,0.18)';
      ctx.lineWidth = 1;
      for (let i = 1; i < dayKeys.length; i++) {
        if (dayKeys[i] === dayKeys[i - 1]) continue;
        const x = (scales.x.getPixelForValue(i - 1) + scales.x.getPixelForValue(i)) / 2;
        ctx.beginPath();
        ctx.moveTo(x, chartArea.top);
        ctx.lineTo(x, chartArea.bottom);
        ctx.stroke();
      }
      ctx.restore();
    }
  };

  APP_STATE.chartInstance = new Chart(ctx, {
    type: 'line',
    data: {
      labels,
      datasets: [{
        label: '實質單價 (TWD)',
        data: prices,
        borderColor: '#10b981',
        backgroundColor: 'rgba(16, 185, 129, 0.12)',
        // Show a true point-to-point trend; no misleading plateau-then-vertical-drop.
        fill: false,
        stepped: false,
        tension: 0,
        borderWidth: 3,
        pointBackgroundColor: '#10b981',
        pointBorderColor: '#ffffff',
        pointBorderWidth: 2,
        pointRadius: history.length > 1 ? 4 : 6,
        pointHoverRadius: 7
      }]
    },
    plugins: [daySeparatorPlugin],
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { display: false },
        tooltip: {
          callbacks: {
            title: items => items.length ? formatBatchDate(history[items[0].dataIndex].crawled_time) : '',
            label: item => {
              const h = history[item.dataIndex];
              return [
                `實質單價：${window.UBER_DATA_CONTRACT.unitMoney(h.eff_price)} TWD`,
                `標價：${window.UBER_DATA_CONTRACT.money(h.price)} TWD`,
                `促銷：${h.promo_type || '無'}`
              ];
            }
          }
        }
      },
      scales: {
        x: {
          grid: { display: false },
          ticks: {
            color: textColor,
            font: { size: 11 },
            maxRotation: 0,
            minRotation: 0,
            autoSkip: false,
            callback: (_, index) => {
              if (index > 0 && dayKeys[index] === dayKeys[index - 1]) return '';
              const dayIndex = uniqueDays.indexOf(dayKeys[index]);
              if (dayIndex % labelInterval !== 0 && dayIndex !== uniqueDays.length - 1) return '';
              return dayKeys[index] ? dayKeys[index].slice(5).replace('-', '/') : '';
            }
          }
        },
        y: {
          grid: { color: gridColor },
          ticks: {
            color: textColor,
            font: { size: 11 },
            callback: v => window.UBER_DATA_CONTRACT.money(v)
          },
          suggestedMin: prices.length ? Math.max(0, Math.min(...prices) * 0.85) : 0,
          suggestedMax: prices.length ? Math.max(...prices) * 1.15 : 1
        }
      }
    }
  });

  lucide.createIcons();
}

function hidePriceHistoryModal() {
  ++priceHistorySequence;
  if (APP_STATE.chartInstance) {
    APP_STATE.chartInstance.destroy();
    APP_STATE.chartInstance = null;
  }
  const modal = document.getElementById('price-history-modal');
  modal.classList.add('hidden');
  modal.classList.remove('flex');
}

// -----------------------------------------------------------------------------
// 9. 事件監聽與控制器綁定
// -----------------------------------------------------------------------------
function sortProductRows(rows, mode, kind) {
  const dir = mode.endsWith('_asc') ? 1 : -1;
  const collator = new Intl.Collator('zh-TW-u-co-stroke', {numeric:true,sensitivity:'base'});
  const cmpNum = (a,b) => a == null ? (b == null ? 0 : 1) : b == null ? -1 : dir*(a-b);
  const price = p => {const n=Number(p.effective_price || p.eff_price || p.current_price);return Number.isFinite(n)&&n>0?n:null;};
  const disc = p => kind==='discounts' ? Number(p.discount_pct)||0 : Math.max(Number(p.discount_pct)||0,Number(p.verified_discount_pct)||0);
  const date = p => {const n=Date.parse(p.listing_started_at || p.first_seen);return Number.isFinite(n)?n:null;};
  rows.sort((a,b) => {
    let n=0;
    if(mode.startsWith('price_')) n=cmpNum(price(a),price(b));
    else if(mode.startsWith('discount_')) n=cmpNum(disc(a),disc(b));
    else if(mode.startsWith('store_name_')) n=dir*collator.compare(a.store_name||'',b.store_name||'');
    else if(mode.startsWith('product_name_')||mode==='name_asc') n=dir*collator.compare(a.product_name||'',b.product_name||'');
    else if(mode.startsWith('new_')) n=cmpNum(date(a),date(b));
    else if(mode.startsWith('savings_')) n=cmpNum(Number(a.savings_amount)||0,Number(b.savings_amount)||0);
    else if(mode==='promo_first') n=Number(isAnyPromotion(b))-Number(isAnyPromotion(a));
    else if(mode.startsWith('rating_')) n=dir*((Number(a.rating_value)||0)-(Number(b.rating_value)||0));
    return n || collator.compare(String(a.store_uuid||a.store_id||''),String(b.store_uuid||b.store_id||'')) || collator.compare(String(a.product_uuid||a.product_id||''),String(b.product_uuid||b.product_id||''));
  });
}

function bindSortControl(prefix, filter, reload) {
  const field = document.getElementById(prefix + '-sort-select');
  const direction = document.getElementById(prefix + '-sort-direction');
  if (!field || !direction) return;
  const special = () => ['promo_first','promo_only'].includes(field.value);
  const apply = () => {
    const dir = direction.dataset.direction === 'desc' ? 'desc' : 'asc';
    direction.disabled = special();
    direction.classList.toggle('opacity-50', special());
    direction.textContent = dir === 'asc' ? '↑ 正序' : '↓ 倒序';
    APP_STATE.filters[filter] = special() ? field.value : field.value + '_' + dir;
  };
  field.addEventListener('change', () => { apply(); reload(1); });
  direction.addEventListener('click', () => {
    direction.dataset.direction = direction.dataset.direction === 'asc' ? 'desc' : 'asc';
    apply(); reload(1);
  });
  apply();
}

function initEventListeners() {
  const applyLocation = async () => {
    const latInput = document.getElementById('location-latitude');
    const lonInput = document.getElementById('location-longitude');
    const radiusInput = document.getElementById('location-radius');
    const errorEl = document.getElementById('location-filter-error');
    const error = validateLocationFilter(latInput?.value, lonInput?.value, radiusInput?.value);
    if (error) {
      if (errorEl) {
        errorEl.textContent = error;
        errorEl.classList.remove('hidden');
      }
      return;
    }
    errorEl?.classList.add('hidden');
    APP_STATE.locationFilter = {
      latitude: Number(latInput.value),
      longitude: Number(lonInput.value),
      radiusKm: Number(radiusInput.value),
      enabled: true
    };
    saveLocationFilter();
    syncLocationFilterUI();
    await loadDashboardData();
    showToast('範圍篩選已套用', `正在顯示 ${APP_STATE.locationFilter.radiusKm} KM 內資料`, 'map-pin', 2500);
  };

  document.getElementById('location-apply')?.addEventListener('click', applyLocation);
  ['location-latitude', 'location-longitude', 'location-radius'].forEach(id => {
    document.getElementById(id)?.addEventListener('keydown', event => {
      if (event.key === 'Enter') applyLocation();
    });
  });
  document.getElementById('location-clear')?.addEventListener('click', async () => {
    APP_STATE.locationFilter = { latitude: null, longitude: null, radiusKm: 5, enabled: false };
    localStorage.removeItem(LOCATION_STORAGE_KEY);
    document.getElementById('location-filter-error')?.classList.add('hidden');
    syncLocationFilterUI();
    await loadDashboardData();
    showToast('已清除範圍篩選', '目前顯示全台灣資料', 'map', 2500);
  });

  // Tab 切換
  document.querySelectorAll('.nav-tab').forEach(tab => {
    tab.addEventListener('click', () => {
      document.querySelectorAll('.nav-tab').forEach(t => {
        t.classList.remove('active', 'bg-red-500', 'text-white', 'shadow-md');
        t.classList.add('text-slate-600', 'dark:text-slate-400');
      });
      tab.classList.add('active', 'bg-red-500', 'text-white', 'shadow-md');
      tab.classList.remove('text-slate-600', 'dark:text-slate-400');

      const target = tab.getAttribute('data-target');
      document.querySelectorAll('.tab-content').forEach(c => c.classList.add('hidden'));
      document.getElementById(target).classList.remove('hidden');
      APP_STATE.currentTab = target;

      if (APP_STATE.fastMode && !APP_STATE.loadedTabs.has(target)) {
        APP_STATE.loadedTabs.add(target);
        const loader = ({'tab-discounts':fetchDiscounts,'tab-stores':fetchNewStores,
          'tab-products':fetchNewProducts,'tab-promos':fetchPromotions,
          'tab-global-search':fetchGlobalProducts})[target];
        if(loader) Promise.resolve(loader(1)).then(result=>{
          if(result===false)APP_STATE.loadedTabs.delete(target);
        }).catch(err=>{APP_STATE.loadedTabs.delete(target);console.error(err);});
      } else if (!APP_STATE.fastMode && target === 'tab-global-search') {
        fetchGlobalProducts(APP_STATE.globalPage || 1);
      }
    });
  });

  // 頂部四大指標卡片點擊直達 Tab
  document.getElementById('stat-card-discount')?.addEventListener('click', () => switchTab('tab-discounts'));
  document.getElementById('stat-card-stores')?.addEventListener('click', () => {
    APP_STATE.filters.storeScope='new';
    APP_STATE.filters.storeSearch='';
    APP_STATE.filters.storeCity='全部';
    document.getElementById('store-scope-select').value='new';
    document.getElementById('store-search-input').value='';
    document.getElementById('store-city-select').value='全部';
    document.getElementById('new-stores-grid').innerHTML='';
    document.getElementById('new-stores-empty').classList.add('hidden');
    document.getElementById('new-stores-counter').textContent='載入中...';
    APP_STATE.loadedTabs.delete('tab-stores');
    switchTab('tab-stores');
  });
  document.getElementById('stat-card-products')?.addEventListener('click', () => {
    APP_STATE.filters.productSearch='';
    document.getElementById('product-search-input').value='';
    document.getElementById('new-products-grid').innerHTML='';
    document.getElementById('new-products-empty').classList.add('hidden');
    document.getElementById('new-products-counter').textContent='載入中...';
    APP_STATE.loadedTabs.delete('tab-products');
    switchTab('tab-products');
  });
  document.getElementById('stat-card-promos')?.addEventListener('click', () => switchTab('tab-promos'));

  // Tab 1: 大特價篩選事件
  document.getElementById('discount-pct-select')?.addEventListener('change', e => {
    APP_STATE.filters.discountMinPct = parseFloat(e.target.value);
    fetchDiscounts(1);
  });

  document.getElementById('discount-savings-select')?.addEventListener('change', e => {
    APP_STATE.filters.discountMinSavings = parseFloat(e.target.value);
    fetchDiscounts(1);
  });

  bindSortControl('discount', 'discountSort', fetchDiscounts);

  document.getElementById('discount-search-input')?.addEventListener('input', debounce(e => {
    APP_STATE.filters.discountSearch = e.target.value;
    fetchDiscounts(1);
  }, 100));

  // 分類標籤點擊
  document.querySelectorAll('.cat-tag').forEach(tag => {
    tag.addEventListener('click', () => {
      document.querySelectorAll('.cat-tag').forEach(t => {
        t.classList.remove('active', 'bg-red-100', 'text-red-700', 'dark:bg-red-950/80', 'dark:text-red-300', 'font-medium');
        t.classList.add('bg-slate-100', 'text-slate-600', 'dark:bg-slate-800', 'dark:text-slate-400');
      });
      tag.classList.add('active', 'bg-red-100', 'text-red-700', 'dark:bg-red-950/80', 'dark:text-red-300', 'font-medium');
      tag.classList.remove('bg-slate-100', 'text-slate-600', 'dark:bg-slate-800', 'dark:text-slate-400');

      APP_STATE.filters.discountCategory = tag.getAttribute('data-cat');
      fetchDiscounts(1);
    });
  });

  // Tab 2: 新店家篩選事件
  document.getElementById('store-search-input')?.addEventListener('input', debounce(e => {
    APP_STATE.filters.storeSearch = e.target.value;
    fetchNewStores(1);
  }, 150));

  document.getElementById('store-city-select')?.addEventListener('change', e => {
    APP_STATE.filters.storeCity = e.target.value;
    fetchNewStores(1);
  });

  bindSortControl('store', 'storeSort', fetchNewStores);

  document.getElementById('store-scope-select')?.addEventListener('change', e => {
    APP_STATE.filters.storeScope = e.target.value;
    document.getElementById('new-stores-grid').innerHTML='';
    document.getElementById('new-stores-empty').classList.add('hidden');
    document.getElementById('new-stores-counter').textContent='載入中...';
    fetchNewStores(1);
  });

  bindSortControl('product', 'productSort', fetchNewProducts);

  // Tab 3: 老店新菜新增可直接輸入的關鍵字搜尋。
  document.getElementById('product-search-input')?.addEventListener('input', debounce(e => {
    APP_STATE.filters.productSearch = e.target.value;
    fetchNewProducts(1);
  }, 150));

  // Tab 4: 促銷活動篩選事件
  document.getElementById('promo-search-input')?.addEventListener('input', debounce(e => {
    APP_STATE.filters.promoSearch = e.target.value;
    fetchPromotions(1);
  }, 150));

  document.getElementById('promo-type-select')?.addEventListener('change', e => {
    APP_STATE.filters.promoType = e.target.value;
    fetchPromotions(1);
  });

  bindSortControl('promo', 'promoSort', fetchPromotions);

  // Tab 5: 全庫搜尋事件
  const globalInput = document.getElementById('global-search-input');
  if (globalInput) {
    globalInput.addEventListener('input', debounce(e => {
      APP_STATE.filters.globalSearch = e.target.value;
      fetchGlobalProducts(1);
    }, 150));

    globalInput.addEventListener('keydown', e => {
      if (e.key === 'Enter') {
        APP_STATE.filters.globalSearch = e.target.value;
        fetchGlobalProducts(1);
      }
    });
  }

  bindSortControl('global', 'globalSort', fetchGlobalProducts);

  document.getElementById('global-city-select')?.addEventListener('change', e => {
    APP_STATE.filters.globalCity = e.target.value;
    fetchGlobalProducts(1);
  });

  // 重新整理按鈕
  document.getElementById('btn-refresh')?.addEventListener('click', async () => {
    const icon = document.getElementById('refresh-icon');
    icon?.classList.add('animate-spin');
    try {
      if (window.UBER_RADAR_CONFIG?.ENABLE_STATIC) {
        const client = await getPackedTursoClient();
        await client.refreshCatalog();
      }
      const result = await loadDashboardData();
      if (result === false) throw new Error('Unable to refresh verified catalog');
      // The dashboard refreshes the discounts tab; reload the currently visible tab too.
      const current = APP_STATE.currentTab;
      const loader = ({'tab-stores':fetchNewStores,'tab-products':fetchNewProducts,
        'tab-promos':fetchPromotions,'tab-global-search':fetchGlobalProducts})[current];
      if (loader) {
        await loader(1);
        APP_STATE.loadedTabs.add(current);
      }
      showToast('資料已刷新', '已重新讀取最新已驗證資料版本', 'check-circle', 2000);
    } catch (error) {
      showDatabaseUnavailable(error);
      showToast('更新失敗', '無法取得最新資料，請稍後重試。', 'alert-triangle', 4000);
    } finally {
      icon?.classList.remove('animate-spin');
    }
  });

  // 彈窗關閉
  document.addEventListener('keydown', e => {
    if (e.key === 'Escape') hidePriceHistoryModal();
  });
  document.getElementById('modal-close-btn')?.addEventListener('click', hidePriceHistoryModal);
  document.getElementById('price-history-modal')?.addEventListener('click', e => {
    if (e.target.id === 'price-history-modal') hidePriceHistoryModal();
  });
}

function switchTab(targetId) {
  const btn = document.querySelector(`.nav-tab[data-target="${targetId}"]`);
  if (btn) btn.click();
}

// -----------------------------------------------------------------------------
// 10. 主題與輔助工具
// -----------------------------------------------------------------------------
function initTheme() {
  const isDark = localStorage.getItem('uber_radar_theme') === 'dark' || 
    (!localStorage.getItem('uber_radar_theme') && window.matchMedia('(prefers-color-scheme: dark)').matches);
  
  if (isDark) {
    document.documentElement.classList.add('dark');
  } else {
    document.documentElement.classList.remove('dark');
  }

  document.getElementById('theme-toggle')?.addEventListener('click', () => {
    const dark = document.documentElement.classList.toggle('dark');
    localStorage.setItem('uber_radar_theme', dark ? 'dark' : 'light');
    if (APP_STATE.chartInstance) {
      const chart = APP_STATE.chartInstance;
      for (const axis of Object.values(chart.options.scales)) {
        axis.grid.color = dark ? 'rgba(255, 255, 255, 0.08)' : 'rgba(0, 0, 0, 0.05)';
        axis.ticks.color = dark ? '#94a3b8' : '#64748b';
      }
      chart.update('none');
    }
  });
}

function debounce(func, delay = 100) {
  let timer = null;
  return function(...args) {
    clearTimeout(timer);
    timer = setTimeout(() => func.apply(this, args), delay);
  };
}

// Dates represent observed listings, not a merchant's independently verified opening date.
function formatListingDate(value) {
  const raw = String(value || '').trim();
  if (!raw) return '日期未記錄';
  if (/^\d{14}$/.test(raw)) return raw.slice(0,4)+'/'+raw.slice(4,6)+'/'+raw.slice(6,8);
  // Date-only and timezone-free source timestamps already represent a local calendar date.
  if (/^\d{4}-\d{2}-\d{2}(?:$|[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?$)/.test(raw)) return raw.slice(0,10).replace(/-/g,'/');
  const date = new Date(raw);
  if (!Number.isFinite(date.getTime())) return '日期未記錄';
  const parts = Object.fromEntries(new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Asia/Taipei', year: 'numeric', month: '2-digit', day: '2-digit'
  }).formatToParts(date).map(p => [p.type, p.value]));
  return parts.year+'/'+parts.month+'/'+parts.day;
}

function formatBatchDate(batchStr) {
  const text = String(batchStr || '');
  if (/^\d{14}$/.test(text)) {
    return `${text.slice(0, 4)}/${text.slice(4, 6)}/${text.slice(6, 8)} ${text.slice(8, 10)}:${text.slice(10, 12)}`;
  }
  const date = new Date(text);
  if (!text || Number.isNaN(date.getTime())) return text;
  const parts = Object.fromEntries(
    new Intl.DateTimeFormat('en-GB', {
      timeZone: 'Asia/Taipei', year: 'numeric', month: '2-digit',
      day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23'
    }).formatToParts(date).map(part => [part.type, part.value])
  );
  return `${parts.year}/${parts.month}/${parts.day} ${parts.hour}:${parts.minute}`;
}

function escapeHtml(str) {
  if (!str) return '';
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#039;');
}

// -----------------------------------------------------------------------------
// 11. Uber Eats 智慧下單跳轉與剪貼簿輔助
// -----------------------------------------------------------------------------
async function openUberEatsOrder(event, url, productName = '', storeName = '') {
  if (event) {
    event.preventDefault();
    event.stopPropagation();
  }

  let targetUrl = safeOrderUrl(url);

  if (!targetUrl || targetUrl === '#' || targetUrl === '') {
    const query = (storeName || productName || '').trim();
    if (query) {
      targetUrl = `https://www.ubereats.com/tw/search?q=${encodeURIComponent(query)}`;
    } else {
      targetUrl = 'https://www.ubereats.com/tw';
    }
  }

  // Open during the click gesture, before asynchronous clipboard access.
  window.open(targetUrl, '_blank', 'noopener,noreferrer');

  if (productName && productName.trim()) {
    const cleanName = productName.trim();
    try {
      if (navigator.clipboard && window.isSecureContext) {
        await navigator.clipboard.writeText(cleanName);
      } else {
        const textArea = document.createElement('textarea');
        textArea.value = cleanName;
        textArea.style.position = 'fixed';
        textArea.style.left = '-999999px';
        document.body.appendChild(textArea);
        textArea.focus();
        textArea.select();
        document.execCommand('copy');
        textArea.remove();
      }
      showToast(
        '已複製商品並開啟店家',
        `已複製「${cleanName}」！已為您開啟店家網頁，可直接在搜尋欄貼上下單。`,
        'copy',
        4000
      );
    } catch (e) {
      showToast(
        '正在前往店家',
        `已為您在新分頁開啟店家，請於菜單中選購「${cleanName}」`,
        'external',
        3500
      );
    }
  } else {
    showToast('前往店家', '已在新分頁開啟店家網頁！', 'external', 3000);
  }

}

function showToast(title, message, iconType = 'copy', duration = 4000) {
  const container = document.getElementById('toast-container');
  if (!container) return;

  const toast = document.createElement('div');
  toast.className = 'pointer-events-auto bg-slate-900/95 dark:bg-slate-800/95 text-white p-4 rounded-2xl shadow-2xl border border-slate-700/50 backdrop-blur-md flex items-start gap-3 transition-all duration-300 transform translate-y-4 opacity-0';
  
  let iconHtml = '';
  if (iconType === 'copy') {
    iconHtml = `<div class="p-2 bg-emerald-500/20 text-emerald-400 rounded-xl shrink-0"><i data-lucide="clipboard-check" class="w-5 h-5"></i></div>`;
  } else if (iconType === 'external') {
    iconHtml = `<div class="p-2 bg-blue-500/20 text-blue-400 rounded-xl shrink-0"><i data-lucide="external-link" class="w-5 h-5"></i></div>`;
  } else {
    iconHtml = `<div class="p-2 bg-amber-500/20 text-amber-400 rounded-xl shrink-0"><i data-lucide="alert-circle" class="w-5 h-5"></i></div>`;
  }

  toast.innerHTML = `
    ${iconHtml}
    <div class="flex-1 min-w-0">
      <h5 class="text-xs font-bold text-slate-100">${escapeHtml(title)}</h5>
      <p class="text-[11px] text-slate-300 mt-0.5 leading-relaxed">${escapeHtml(message)}</p>
    </div>
    <button onclick="this.parentElement.remove()" class="text-slate-400 hover:text-white transition-colors p-1">
      <i data-lucide="x" class="w-3.5 h-3.5"></i>
    </button>
  `;

  container.appendChild(toast);
  lucide.createIcons({ root: toast });

  requestAnimationFrame(() => {
    toast.classList.remove('translate-y-4', 'opacity-0');
    toast.classList.add('translate-y-0', 'opacity-100');
  });

  setTimeout(() => {
    toast.classList.remove('translate-y-0', 'opacity-100');
    toast.classList.add('translate-y-4', 'opacity-0');
    setTimeout(() => toast.remove(), 300);
  }, duration);
}

function safeOrderUrl(value) {
  try {
    const url = new URL(String(value || '').replace(/&amp;/g, '&'));
    return url.protocol === 'https:' && ['www.ubereats.com', 'ubereats.com'].includes(url.hostname)
      && !url.username && !url.password ? url.href : '#';
  } catch { return '#'; }
}

// Dataset text is data, never executable HTML event-handler code.
document.addEventListener('click', event => {
  const element = event.target.closest('[data-action][data-args]');
  if (!element) return;
  try {
    const args = JSON.parse(element.dataset.args);
    if (element.dataset.action === 'history') showPriceHistoryModal(...args);
    else if (element.dataset.action === 'order') openUberEatsOrder(event, ...args);
  } catch (error) { console.error('Invalid action data', error); }
});
