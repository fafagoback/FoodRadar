/**
 * FoodRadar - 前端分析儀表板核心互動邏輯
 * 資料唯一來源：Hugging Face 壓縮 SQLite (compact-web-v2 + sql.js-httpvfs)
 */

const PAGE_SIZE = 50;

// A restored or refreshed page may no longer exist in the current dataset.
function validResultPage(page, total) {
  return Number.isInteger(total) && total >= 0
    ? Math.min(page, Math.max(1, Math.ceil(total / PAGE_SIZE)))
    : page;
}

let APP_STATE = {
  loadedTabs: new Set(),
  currentTab: 'tab-discounts',
  stats: {},

  // Tab 1: 今日大特價
  discounts: [],
  discountsTotal: 0,
  discountsHasNext: false,
  discountsPage: 1,

  // Tab 2: 新進店家
  filteredStores: [],
  storesTotal: 0,
  storesHasNext: false,
  storesPage: 1,

  // Tab 3: 老店新菜
  filteredProducts: [],
  productsTotal: 0,
  productsHasNext: false,
  productsPage: 1,

  // Tab 4: 促銷活動
  filteredPromotions: [],
  promosTotal: 0,
  promosHasNext: false,
  promosPage: 1,

  // Tab 5: 全庫檢索
  allProducts: [],
  globalProducts: [],
  globalPage: 1,
  globalTotalPages: 1,
  globalTotalItems: 0,
  globalHasNext: false,

  chartInstance: null,
  filters: {
    discountMinPct: 30,
    discountMinSavings: 0,
    discountSort: 'discount_desc',
    discountSearch: '',

    storeSearch: '',
    storeScope: 'new',
    storeCity: '全部',
    storeSort: 'new_desc',

    productSearch: '',
    productDays: 7,
    productPrice: 'all',
    productPromo: 'all',
    productSort: 'new_desc',

    promoSearch: '',
    promoType: '全部',
    promoSort: 'price_asc',

    globalSearch: '',
    globalCity: '全部',
    globalDays: 0,
    globalPrice: 'all',
    globalPromo: 'all',
    globalSort: 'price_asc'
  }
};

// -----------------------------------------------------------------------------
// 0. 版本追蹤與即時發佈自動偵測
// -----------------------------------------------------------------------------
// -----------------------------------------------------------------------------
// 1. SQLite Catalog 客戶端與首頁載入
// -----------------------------------------------------------------------------
const CATALOG_URL = new URL('./sqlite-catalog.js', document.currentScript?.src || window.location.href).href;
let CATALOG_CLIENT = null;
let storeSearchSequence = 0;
let discountsSearchSequence = 0;
let newProductsSearchSequence = 0;
let promotionsRequestSequence = 0;
let globalSearchSequence = 0;

async function getCatalogClient() {
  if (!CATALOG_CLIENT) {
    CATALOG_CLIENT = await import(CATALOG_URL);
  }
  return CATALOG_CLIENT;
}

// Shared fresh-document lifecycle (FR and FRT).
// The only retained query results live in APP_STATE of this document.
const DASHBOARD_VIEWS = {
  'tab-discounts': 'discounts',
  'tab-stores': 'new-stores',
  'tab-products': 'new-products',
  'tab-promos': 'promos',
  'tab-global-search': 'global-products'
};
const DASHBOARD_LOADING_IDS=['batch-time-text','stat-big-discounts','stat-max-savings',
  'stat-new-stores','stat-total-stores','stat-new-products','stat-promotions',
  'new-stores-counter','new-products-counter','promos-counter','global-counter','discounts-counter'];
function dashboardScope() {
  const f=APP_STATE.locationFilter;
  return JSON.stringify([Boolean(f?.enabled),f?.enabled?Number(f.latitude):null,
    f?.enabled?Number(f.longitude):null,f?.enabled?Number(f.radiusKm):null]);
}
function initDashboardLoading(){
  for(const id of DASHBOARD_LOADING_IDS){
    const el=document.getElementById(id);
    if(!el)continue;
    const sync=()=>el.classList.toggle('frt-loading-text',/^(?:讀取|載入|計算)中[.…]*$/.test(el.textContent.trim()));
    sync();
    new MutationObserver(sync).observe(el,{childList:true,characterData:true,subtree:true});
  }
}
function setViewLoading(tab){
  const prefix=DASHBOARD_VIEWS[tab];
  if(!prefix)return;
  const grid=document.getElementById(prefix+'-grid');
  if(grid){
    grid.style.opacity='1';
    grid.setAttribute('aria-busy','true');
    const row=document.createElement('tr'),td=document.createElement('td');
    td.colSpan=grid.closest('table')?.tHead?.rows[0]?.cells.length||8;
    td.className='py-12 text-center frt-loading-text';
    td.textContent='讀取中…';
    row.appendChild(td);
    grid.replaceChildren(row);
  }
  document.getElementById(prefix+'-empty')?.classList.add('hidden');
  const pagination=document.getElementById(prefix==='global-products'?'global-pagination':prefix+'-pagination');
  if(pagination)pagination.replaceChildren();
  const counter=document.getElementById(prefix==='global-products'?'global-counter':prefix+'-counter');
  if(counter)counter.textContent='讀取中…';
}
function markDashboardLoading(){
  for(const id of DASHBOARD_LOADING_IDS){
    const el=document.getElementById(id);
    if(el)el.textContent='讀取中…';
  }
  for(const tab of Object.keys(DASHBOARD_VIEWS))setViewLoading(tab);
}
async function startDashboard(){
  // Discard the legacy persisted rendering once; never read or write it.
  try{sessionStorage.removeItem('foodradar-view-v1:'+(window.location?.pathname||'/'));}catch{}
  APP_STATE.loadedTabs.clear();
  markDashboardLoading();
  APP_STATE.loadedTabs.add('tab-discounts');
  const task=async()=>{
    try{
      const ok=await loadDashboardData();
      if(ok!==true)APP_STATE.loadedTabs.delete('tab-discounts');
      return ok;
    }catch(error){
      APP_STATE.loadedTabs.delete('tab-discounts');
      return showDatabaseUnavailable(error);
    }
  };
  return typeof frtRunDashboard==='function'?frtRunDashboard(task):task();
}
// End shared fresh-document lifecycle.

async function bootstrap() {
  if (window.__FR_ENTRY_READY__ && !await window.__FR_ENTRY_READY__) return;
  initTheme();
  initEventListeners();
  initDashboardLoading();
  await startDashboard();
  if (window.lucide) lucide.createIcons();
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', bootstrap);
} else {
  bootstrap();
}

function showDatabaseUnavailable(error, gridId) {
  console.error('FoodRadar dataset query failed:', error);
  if (!gridId) window.__FR_LAST_LOAD_ERROR__ = String(error?.message || error);
  const message = /查詢範圍過大/.test(String(error?.message || ''))
    ? '搜尋範圍太廣，請增加關鍵字或縮小地區。'
    : '資料暫時無法載入，請稍後重新查詢。';
  for (const id of gridId ? [gridId] : ['discounts-grid', 'new-stores-grid', 'new-products-grid', 'promos-grid', 'global-products-grid']) {
    const el = document.getElementById(id);
    if (el) {
      el.style.opacity = '1';
      el.removeAttribute('aria-busy');
      const tab=Object.keys(DASHBOARD_VIEWS).find(t=>DASHBOARD_VIEWS[t]+'-grid'===id);
      if(tab)APP_STATE.loadedTabs.delete(tab);
      el.innerHTML = '';
      if(el.tagName==='TBODY'){
        const row=document.createElement('tr'),td=document.createElement('td');
        td.colSpan=el.closest('table')?.tHead?.rows[0]?.cells.length || 6;td.className='py-12 text-center';td.textContent=message;
        row.appendChild(td);el.appendChild(row);
      }else{
        const hint=document.createElement('p');
        hint.className='col-span-full py-12 text-center';
        hint.textContent=message;el.append(hint);
      }
    }
  }
  if (!gridId) {
    updateStatsUI({ latest_batch_formatted: '資料載入失敗', intelligence_unavailable: true });
    const totalEl = document.getElementById('stat-total-stores');
    if (totalEl) totalEl.textContent = '資料暫時無法取得';
  }
  return false;
}

async function loadDashboardData() {
  if (!window.UBER_RADAR_CONFIG?.ENABLE_SQLITE) {
    return showDatabaseUnavailable(new Error('FoodRadar SQLite dataset is not configured'));
  }
  try {
    window.__FR_LAST_LOAD_ERROR__ = null;
    const client = await getCatalogClient();
    const [meta, summary] = await Promise.all([client.metadata(), client.fastSummary()]);
    const exactDiscountCount = await client.discountCount({
      keyword: APP_STATE.filters.discountSearch.trim(),
      minDiscount: APP_STATE.filters.discountMinPct,
      minSavings: APP_STATE.filters.discountMinSavings
    });
    updateStatsUI({
      latest_batch: meta.latest_batch,
      latest_batch_formatted: meta.latest_processed_at || formatBatchDate(meta.latest_batch),
      discovery_started_at: meta.discovery_started_at || null,
      active_products: Number(meta.published_searchable_products || meta.active_products || 0),
      current_verified_products: Number(meta.current_verified_products || 0),
      active_comparable_products: Number(meta.active_comparable_products || 0),
      seven_day_reference_products: Number(meta.seven_day_reference_products || 0),
      seven_day_verified_dates: meta.seven_day_verified_dates || [],
      seven_day_history_incomplete: Boolean(meta.seven_day_history_incomplete),
      active_platform_promotions: Number(meta.active_platform_promotions || 0),
      total_monitored_stores: Number(meta.source_counts?.stores || 0),
      total_monitored_products: Number(meta.source_counts?.products || 0),
      big_discounts_count: Number(exactDiscountCount),
      new_stores_count: Number(summary.stores || 0),
      new_products_count: Number(summary.newProducts || 0),
      promotions_count: Number(summary.promotions || 0),
      max_savings_twd: Number(summary.maxSavings || 0)
    });
    if (await fetchDiscounts(APP_STATE.discountsPage || 1) !== true) return false;
    APP_STATE.loadedTabs.add('tab-discounts');
    return true;
  } catch (error) {
    return showDatabaseUnavailable(error);
  }
}

function formatDisplayBatchTime(value) {
  const raw = String(value || '').trim();
  if (!raw) return '已載入';
  const date = new Date(raw);
  if (Number.isNaN(date.getTime())) {
    const match = raw.match(/^(\d{4})[-/](\d{1,2})[-/](\d{1,2})[ T](\d{1,2}):(\d{2})/);
    return match ? `${match[1]}/${match[2].padStart(2, '0')}/${match[3].padStart(2, '0')} ${match[4].padStart(2, '0')}:${match[5]}` : raw;
  }
  const formatter = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Asia/Taipei', year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', hourCycle: 'h23'
  });
  const parts = Object.fromEntries(formatter.formatToParts(date).map(({type, value}) => [type, value]));
  return `${parts.year}/${parts.month}/${parts.day} ${parts.hour}:${parts.minute}`;
}

function formatDiscoveryUpdateTime(value) {
  if (!value || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/.test(String(value))) return '更新時間尚未記錄';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return '更新時間尚未記錄';
  const formatter = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Asia/Taipei', year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', hourCycle: 'h23'
  });
  const parts = Object.fromEntries(formatter.formatToParts(date).map(({type, value}) => [type, value]));
  return `更新至${parts.year}/${parts.month}/${parts.day} ${parts.hour}:${parts.minute}`;
}

function updateStatsUI(stats) {
  APP_STATE.stats = stats;
  document.getElementById('batch-time-text').textContent = stats.intelligence_unavailable ? '資料載入失敗' : formatDiscoveryUpdateTime(stats.discovery_started_at);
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
      coverage.textContent = `已收錄 ${current.toLocaleString()} 件商品，${Number(stats.current_verified_products || 0).toLocaleString()} 件最近可外送；${week.toLocaleString()} 件可比較七日價格，${promos.toLocaleString()} 件有平台優惠。`;
      if (stats.seven_day_history_incomplete) {
        coverage.textContent += ' 部分商品的價格紀錄尚不足七天，實際售價請以下單頁面為準。';
      }
    }
  }
  document.getElementById('stat-new-stores').textContent = (stats.new_stores_count ?? stats.total_stores ?? 0).toLocaleString();
  document.getElementById('stat-new-products').textContent = (stats.new_products_count ?? 0).toLocaleString();
  document.getElementById('stat-promotions').textContent = (stats.promotions_count ?? 0).toLocaleString();
  document.getElementById('stat-max-savings').textContent = stats.max_savings_twd > 0 ? `現省最高 $${stats.max_savings_twd}` : '暫無資料';
  if (stats.intelligence_unavailable) {
    for (const id of ['stat-big-discounts', 'stat-new-stores', 'stat-new-products', 'stat-promotions']) {
      document.getElementById(id).textContent = '待同步';
    }
  }
  document.getElementById('stat-total-stores').textContent = `總監控 ${(stats.total_monitored_stores || stats.total_stores || 0).toLocaleString()} 間`;
}

// -----------------------------------------------------------------------------
// 2. TAB 1: 今日大特價 (-30%+)
// -----------------------------------------------------------------------------
async function fetchDiscounts(page = 1) {
  setViewLoading('tab-discounts');
  const requestId = ++discountsSearchSequence;
  APP_STATE.discountsPage = page;
  const { discountMinPct, discountMinSavings, discountSort, discountSearch } = APP_STATE.filters;
  try {
    const client = await getCatalogClient();
    const response = await client.searchProductsPage({
      kind: 'discounts',
      page,
      keyword: discountSearch.trim(),
      minDiscount: discountMinPct,
      minSavings: discountMinSavings,
      sort: discountSort
    });
    if (requestId !== discountsSearchSequence) return;
    const validPage = validResultPage(page, response.total);
    if (validPage !== page) return fetchDiscounts(validPage);
    APP_STATE.discounts = response.rows;
    APP_STATE.discountsTotal = response.total;
    APP_STATE.discountsHasNext = response.hasNext;
    renderDiscounts();
    return true;
  } catch (err) {
    if (requestId !== discountsSearchSequence) return;
    return showDatabaseUnavailable(err, 'discounts-grid');
  }
}

function changeDiscountsPage(page) {
  fetchDiscounts(page);
  smoothScrollToTab('tab-discounts');
}

function renderPagedSection({
  gridId,
  emptyId,
  paginationId,
  counterId = null,
  counterUnit = '',
  items = [],
  page = 1,
  rawTotal = null,
  hasNext = false,
  onPageChange,
  renderCard
}) {
  const container = document.getElementById(gridId);
  container?.removeAttribute('aria-busy');
  const emptyView = document.getElementById(emptyId);
  const unknownTotal = rawTotal == null;
  const total = rawTotal ?? items.length;
  const totalPages = unknownTotal ? page + (hasNext ? 1 : 0) : (Math.ceil(total / PAGE_SIZE) || 1);

  if (counterId) {
    const counterEl = document.getElementById(counterId);
    if (counterEl) {
      counterEl.textContent = unknownTotal
        ? `至少 ${((page - 1) * PAGE_SIZE + items.length).toLocaleString()} ${counterUnit}`
        : `${total.toLocaleString()} ${counterUnit}`;
    }
  }

  if (total === 0) {
    container.innerHTML = '';
    emptyView.classList.remove('hidden');
    renderPaginationComponent({
      containerId: paginationId,
      currentPage: 1,
      totalPages: 0,
      totalItems: 0,
      pageSize: PAGE_SIZE,
      onPageChange
    });
    return;
  }

  emptyView.classList.add('hidden');
  container.innerHTML = items.map(renderCard).join('');
  renderPaginationComponent({
    containerId: paginationId,
    currentPage: page,
    totalPages,
    totalItems: unknownTotal ? null : total,
    hasNextPage: Boolean(hasNext),
    pageSize: PAGE_SIZE,
    onPageChange
  });
  lucide.createIcons();
}


function swissShortDate(raw) {
  const text = String(raw ?? '').trim();
  if (!text) return '';
  // Compact crawl timestamps are YYYYMMDD or YYYYMMDDHHmmss, not ISO dates.
  if (/^\d{8}(?:\d{6})?$/.test(text)) {
    const month = Number(text.slice(4, 6));
    const day = Number(text.slice(6, 8));
    return month >= 1 && month <= 12 && day >= 1 && day <= 31 ? `${month}/${day}` : '';
  }
  const date = /^\d{10}$/.test(text) ? new Date(Number(text) * 1000) : new Date(text);
  if (!Number.isFinite(date.getTime())) return '';
  return new Intl.DateTimeFormat('en-US', {timeZone: 'Asia/Taipei', month: 'numeric', day: 'numeric'}).format(date);
}
function swissReferenceDate(item) {
  const direct = item.seven_day_reference_at || item.seven_day_reference_date ||
    item.reference_price_date || item.reference_price_at || item.baseline_date;
  if (direct) return swissShortDate(direct);
  // recent_prices is already part of the compact store record; no additional request.
  try {
    const value = typeof item.recent_prices === 'string' ? JSON.parse(item.recent_prices) : item.recent_prices;
    if (!Array.isArray(value)) return '';
    const target = Number(item.original_price);
    const possible = value.map(row => {
      if (Array.isArray(row)) return {date: row[0], price: Number(row[1])};
      if (row && typeof row === 'object') return {
        date: row.date || row.day || row.observed_at || row.timestamp || row.at,
        price: Number(row.effective_price ?? row.price ?? row.unit_price)
      };
      return null;
    }).filter(row => row && row.date && Number.isFinite(row.price) && Math.abs(row.price - target) < 0.01);
    const match = possible.find(row => swissShortDate(row.date));
    return match ? swissShortDate(match.date) : '';
  } catch (_) {
    return '';
  }
}
// Google Maps search links use the existing shop address, never a separate API.
function storeMapAddress(row) {
  const street = String(row.street_address || row.address || '').trim();
  const parts = [row.city, row.locality, street].map(v => String(v || '').trim()).filter(Boolean);
  return parts.filter((part, i) => !parts.some((other, j) => i !== j && other.includes(part) && (other !== part || j < i))).join(' ');
}

function storeMapLink(row) {
  const name = String(row.store_name || row.name || '').trim();
  const address = storeMapAddress(row);
  const query = [name, address].filter(Boolean).join(' ');
  if (!query) return '—';
  const url = 'https://www.google.com/maps/search/?api=1&query=' + encodeURIComponent(query);
  return '<a class="text-blue-600 dark:text-blue-400 underline" href="' + escapeHtml(url) + '" target="_blank" rel="noopener noreferrer" title="在 Google Maps 查看店家及評論">' + escapeHtml(name || address) + '</a>';
}

function renderDiscountCard(item) {
  const orderUrl=item.order_action_url||'#';
  const oldDate=swissReferenceDate(item);
  const currentDate=swissShortDate(item.discount_started_at);
  const discount=Number(item.discount_pct).toLocaleString('zh-TW',{maximumFractionDigits:1});
  const money=window.UBER_DATA_CONTRACT.unitMoney;
  return `
    <tr class="swiss-deal-row">
      <td class="deal-store">${storeMapLink(item)}</td>
      <td class="deal-product">${escapeHtml(item.product_name)}</td>
      <td class="deal-prices">
        <span class="deal-price-before">${money(item.original_price)}${oldDate ? ` (${oldDate})` : ''}</span>
        <span class="deal-price-arrow">→</span>
        <span class="deal-price-after">${money(item.current_price)}</span>${currentDate ? ` <span class="deal-date-after">(${currentDate})</span>` : ''}
      </td>
      <td class="deal-discount">−${discount}%</td>
      <td class="deal-saving">${money(item.savings_amount)}</td>
      <td class="deal-actions">
        <button type="button" data-action="history" data-args='${escapeHtml(JSON.stringify([item.store_uuid || item.store_id || '', item.product_uuid || item.product_id,item.product_name,item.store_name,orderUrl,storeMapAddress(item)]))}'>價格歷史</button>
        <a href="${escapeHtml(safeOrderUrl(orderUrl))}" target="_blank" rel="noopener noreferrer" data-action="order" data-args='${escapeHtml(JSON.stringify([orderUrl,item.product_name,item.store_name]))}'>前往下單</a>
      </td>
    </tr>`;
}

async function copyDiscountTable(){
  const items=APP_STATE.discounts||[];
  if(!items.length){showToast('沒有可複製的商品','請先完成搜尋。','info',2000);return;}
  const money=window.UBER_DATA_CONTRACT.unitMoney;
  const clean=v=>String(v??'').replace(/[\t\r\n]+/g,' ').trim();
  const rows=[['店家','商品','價格變化','降幅','現省']];
  for(const p of items){
    const oldDate=swissReferenceDate(p), currentDate=swissShortDate(p.discount_started_at);
    const before=money(p.original_price)+(oldDate?` (${oldDate})`:'');
    const after=money(p.current_price)+(currentDate?` (${currentDate})`:'');
    rows.push([p.store_name,p.product_name,`${before} → ${after}`,`−${Number(p.discount_pct).toLocaleString('zh-TW',{maximumFractionDigits:1})}%`,money(p.savings_amount)]);
  }
  const tsv=rows.map(row=>row.map(clean).join('\t')).join('\n');
  try{await navigator.clipboard.writeText(tsv);showToast('已複製',`本頁 ${items.length} 筆可貼到 Excel。`,'check-circle',2500);}
  catch(error){console.warn('Copy table unavailable',error);showToast('無法自動複製','請直接選取表格內容複製。','alert-triangle',3500);}
}

async function copyListTable(gridId) {
  const body = document.getElementById(gridId);
  const table = body?.closest('table');
  const rows = [...(body?.rows || [])].filter(row=>row.cells.length>1);
  if (!table || !rows.length) {showToast('沒有可複製的資料','請先完成搜尋。','info',2000);return;}
  const clean = v=>String(v??'').replace(/[\t\r\n]+/g,' ').trim();
  const cells = row=>Array.from(row.cells).slice(0,-1).map(cell=>clean(cell.innerText)).join('\t');
  const tsv = [cells(table.tHead.rows[0]), ...rows.map(cells)].join('\n');
  try {await navigator.clipboard.writeText(tsv);showToast('已複製','本頁 '+rows.length+' 筆可貼到 Excel。','check-circle',2500);}
  catch (_) {showToast('無法自動複製','請直接選取表格內容複製。','alert-triangle',3500);}
}

function renderDiscounts() {
  const items = APP_STATE.discounts || [];
  const statMaxSavingsEl = document.getElementById('stat-max-savings');
  if (statMaxSavingsEl && items.length > 0) {
    const maxSavings = Number(APP_STATE.stats?.max_savings_twd || 0);
    statMaxSavingsEl.textContent = maxSavings > 0 ? `現省最高 ${window.UBER_DATA_CONTRACT.unitMoney(maxSavings)}` : '暫無資料';
  }

  renderPagedSection({
    gridId: 'discounts-grid',
    emptyId: 'discounts-empty',
    paginationId: 'discounts-pagination',
    items,
    page: APP_STATE.discountsPage || 1,
    rawTotal: APP_STATE.discountsTotal,
    hasNext: APP_STATE.discountsHasNext,
    onPageChange: 'changeDiscountsPage',
    renderCard: renderDiscountCard
  });
}

// -----------------------------------------------------------------------------
// 3. TAB 2: 新進店家速報
// -----------------------------------------------------------------------------
async function fetchNewStores(page = 1) {
  setViewLoading('tab-stores');
  const sequence = ++storeSearchSequence;
  APP_STATE.storesPage = page;
  const { storeSearch, storeCity, storeSort, storeScope } = APP_STATE.filters;
  try {
    const client = await getCatalogClient();
    const result = await client.searchStoresPage({
      page,
      keyword: storeSearch,
      city: storeCity,
      newOnly: storeScope !== 'all',
      sort: storeSort
    });
    if (sequence !== storeSearchSequence) return;
    const validPage = validResultPage(page, result.total);
    if (validPage !== page) return fetchNewStores(validPage);
    APP_STATE.filteredStores = result.rows;
    APP_STATE.storesTotal = result.total;
    APP_STATE.storesHasNext = result.hasNext;
    renderNewStores();
    return true;
  } catch (err) {
    if (sequence === storeSearchSequence) return showDatabaseUnavailable(err, 'new-stores-grid');
  }
}

function changeStoresPage(page) {
  fetchNewStores(page);
  smoothScrollToTab('tab-stores');
}

function renderStoreCard(store) {
  const count = v => v == null ? '—' : Number(v).toLocaleString('zh-TW');
  const orderUrl = store.order_action_url || store.store_url || '';
  return `<tr>
    <td class="deal-product">${storeMapLink(store)}</td>
    <td>${escapeHtml([store.locality,store.street_address].filter(Boolean).join(' ') || '—')}</td>
    <td>${escapeHtml(store.cuisines || '特色餐飲')}</td>
    <td>${escapeHtml(formatListingDate(store.first_seen))}</td>
    <td>${store.rating_value ? escapeHtml(String(store.rating_value))+' ('+count(store.review_count || 0)+')' : '尚無評分'}</td>
    <td>${count(store.total_menu_items)}</td>
    <td class="deal-actions"><a href="${escapeHtml(safeOrderUrl(orderUrl || '#'))}" target="_blank" rel="noopener noreferrer" data-action="order" data-args='${escapeHtml(JSON.stringify([orderUrl,'',store.store_name]))}'>瀏覽店家</a></td>
  </tr>`;
}

function renderNewStores() {
  renderPagedSection({
    gridId: 'new-stores-grid',
    emptyId: 'new-stores-empty',
    paginationId: 'new-stores-pagination',
    counterId: 'new-stores-counter',
    counterUnit: '間店家',
    items: APP_STATE.filteredStores || [],
    page: APP_STATE.storesPage || 1,
    rawTotal: APP_STATE.storesTotal,
    hasNext: APP_STATE.storesHasNext,
    onPageChange: 'changeStoresPage',
    renderCard: renderStoreCard
  });
}

// -----------------------------------------------------------------------------
// 4. TAB 3: 老店新菜推薦
// -----------------------------------------------------------------------------
async function fetchNewProducts(page = 1) {
  setViewLoading('tab-products');
  const requestId = ++newProductsSearchSequence;
  APP_STATE.productsPage = page;
  const { productSearch, productSort, productDays, productPrice, productPromo } = APP_STATE.filters;
  try {
    const client = await getCatalogClient();
    const result = await client.searchProductsPage({
      kind: 'newProducts',
      page,
      keyword: productSearch.trim(),
      newDays: productDays,
      priceRange: productPrice,
      newPromo: productPromo,
      sort: productSort
    });
    if (requestId !== newProductsSearchSequence) return;
    const validPage = validResultPage(page, result.total);
    if (validPage !== page) return fetchNewProducts(validPage);
    APP_STATE.filteredProducts = result.rows;
    APP_STATE.productsTotal = result.total;
    APP_STATE.productsHasNext = result.hasNext;
    renderNewProducts();
    return true;
  } catch (err) {
    if (requestId === newProductsSearchSequence) return showDatabaseUnavailable(err, 'new-products-grid');
  }
}

function changeProductsPage(page) {
  fetchNewProducts(page);
  smoothScrollToTab('tab-products');
}

function renderNewProductCard(prod) {
  const info = productPromo(prod);
  const orderUrl = prod.order_action_url || '';
  const promo = [info.isPromo ? prod.promo_type : '', info.discountText ? '折合 '+info.discountText : ''].filter(Boolean).join(' · ');
  return `<tr>
    <td class="deal-store">${storeMapLink(prod)}</td>
    <td class="deal-product">${escapeHtml(prod.product_name)}</td>
    <td class="deal-prices ${info.isPromo?'list-promo-price':''}">${window.UBER_DATA_CONTRACT.unitMoney(info.displayPrice)}${info.totalQty>1?' /件':''}</td>
    <td>${escapeHtml(formatListingDate(prod.listing_started_at || prod.first_seen))}</td>
    <td>${escapeHtml(formatListingDate(prod.store_first_seen))}</td>
    <td>${promo?'<span class="list-promo-price">'+escapeHtml(promo)+'</span>':''}${prod.description?'<div class="list-secondary">'+escapeHtml(prod.description)+'</div>':(!promo?'—':'')}</td>
    <td class="deal-actions"><a href="${escapeHtml(safeOrderUrl(orderUrl || '#'))}" target="_blank" rel="noopener noreferrer" data-action="order" data-args='${escapeHtml(JSON.stringify([orderUrl,prod.product_name,prod.store_name]))}'>前往點餐</a></td>
  </tr>`;
}

function renderNewProducts() {
  renderPagedSection({
    gridId: 'new-products-grid',
    emptyId: 'new-products-empty',
    paginationId: 'new-products-pagination',
    counterId: 'new-products-counter',
    counterUnit: '道新品',
    items: APP_STATE.filteredProducts || [],
    page: APP_STATE.productsPage || 1,
    rawTotal: APP_STATE.productsTotal,
    hasNext: APP_STATE.productsHasNext,
    onPageChange: 'changeProductsPage',
    renderCard: renderNewProductCard
  });
}

// -----------------------------------------------------------------------------
// 5. TAB 4: 折扣活動專區
// -----------------------------------------------------------------------------
async function fetchPromotions(page = 1) {
  setViewLoading('tab-promos');
  const requestId = ++promotionsRequestSequence;
  const counter = document.getElementById('promos-counter');
  if (counter) {
    counter.textContent = '讀取中…';
    counter.dataset.filterReady = 'false';
  }
  APP_STATE.promosPage = page;
  const { promoSearch, promoType, promoSort } = APP_STATE.filters;
  try {
    const client = await getCatalogClient();
    const result = await client.searchProductsPage({
      kind: 'promos',
      page,
      keyword: promoSearch.trim(),
      promoType,
      sort: promoSort
    });
    if (requestId !== promotionsRequestSequence) return;
    const validPage = validResultPage(page, result.total);
    if (validPage !== page) return fetchPromotions(validPage);
    APP_STATE.filteredPromotions = result.rows;
    APP_STATE.promosTotal = result.total;
    APP_STATE.promosHasNext = result.hasNext;
    renderPromotions();
    if (counter) {
      counter.dataset.filterReady = 'true';
      counter.dataset.filterType = promoType || '全部';
    }
    return true;
  } catch (err) {
    if (requestId === promotionsRequestSequence) return showDatabaseUnavailable(err, 'promos-grid');
  }
}

function changePromosPage(page) {
  fetchPromotions(page);
  smoothScrollToTab('tab-promos');
}

function renderPromotionCard(p) {
  const info = productPromo(p);
  const multi = info.totalQty > 1;
  const money = window.UBER_DATA_CONTRACT.unitMoney;
  const percent = Number(p.discount_pct).toLocaleString('zh-TW',{maximumFractionDigits:1});
  const label = isPlatformPromotion(p) ? (p.promo_type && p.promo_type !== '無' ? p.promo_type : '多件優惠') : '省錢怪獸實質降價 '+percent+'%';
  const orderUrl = p.order_action_url || '';
  return `<tr>
    <td class="deal-store">${storeMapLink(p)}</td>
    <td class="deal-product">${escapeHtml(p.product_name)}</td>
    <td class="deal-prices">${money(p.price)}${multi?'（共 '+info.totalQty+' 件）':''}${p.display_original_price>p.price?'<div class="list-secondary">平台參考價 <s>'+money(p.display_original_price)+'</s>（非歷史價）</div>':''}</td>
    <td class="deal-prices list-promo-price">${money(multi?info.effPrice:p.price)}${multi?' /件':''}</td>
    <td><span class="list-promo-price">${escapeHtml(label)}</span>${multi&&info.discountText?'<div class="list-secondary">折合 '+escapeHtml(info.discountText)+'</div>':''}${isVerifiedPriceDeal(p)&&isPlatformPromotion(p)?'<div class="list-promo-price">另有實質降價 '+percent+'%</div>':''}${p.cart_promo_label?'<div class="list-secondary">另有滿額活動：'+escapeHtml(p.cart_promo_label)+'（不計入單品折扣）</div>':''}</td>
    <td class="deal-actions"><a href="${escapeHtml(safeOrderUrl(orderUrl || '#'))}" target="_blank" rel="noopener noreferrer" data-action="order" data-args='${escapeHtml(JSON.stringify([orderUrl,p.product_name,p.store_name]))}'>前往搶購</a></td>
  </tr>`;
}

function renderPromotions() {
  renderPagedSection({
    gridId: 'promos-grid',
    emptyId: 'promos-empty',
    paginationId: 'promos-pagination',
    counterId: 'promos-counter',
    counterUnit: '筆特惠',
    items: APP_STATE.filteredPromotions || [],
    page: APP_STATE.promosPage || 1,
    rawTotal: APP_STATE.promosTotal,
    hasNext: APP_STATE.promosHasNext,
    onPageChange: 'changePromosPage',
    renderCard: renderPromotionCard
  });
}

// -----------------------------------------------------------------------------
// 6. TAB 5: 全庫商品即時檢索
// -----------------------------------------------------------------------------
async function fetchGlobalProducts(page = 1) {
  setViewLoading('tab-global-search');
  const sequence = ++globalSearchSequence;
  APP_STATE.globalPage = page;
  const sortMode = APP_STATE.filters.globalSort || 'price_asc';
  const rawSearch = (APP_STATE.filters.globalSearch || '').trim();
  const cityFilter = APP_STATE.filters.globalCity || '全部';

  try {
    const client = await getCatalogClient();
    const updateExactCount = total => {
      if (sequence !== globalSearchSequence || APP_STATE.globalPage !== page || validResultPage(page, total) !== page) return;
      APP_STATE.globalTotalItems = total;
      APP_STATE.globalTotalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));
      APP_STATE.globalHasNext = page * PAGE_SIZE < total;
      renderPaginationComponent({
        containerId: 'global-pagination',
        currentPage: page,
        totalPages: APP_STATE.globalTotalPages,
        totalItems: total,
        pageSize: PAGE_SIZE,
        hasNextPage: APP_STATE.globalHasNext,
        onPageChange: 'changeGlobalPage'
      });
    };
    const response = await client.searchProductsPage({
      kind: 'global',
      page,
      keyword: rawSearch,
      city: cityFilter,
      newDays: APP_STATE.filters.globalDays,
      priceRange: APP_STATE.filters.globalPrice,
      newPromo: APP_STATE.filters.globalPromo,
      sort: sortMode,
      onCount: updateExactCount,
      shouldCount: () => sequence === globalSearchSequence
    });
    if (sequence !== globalSearchSequence) return;
    const validPage = validResultPage(page, response.total);
    if (validPage !== page) return fetchGlobalProducts(validPage);
    APP_STATE.globalProducts = response.rows;
    APP_STATE.globalTotalItems = response.total;
    APP_STATE.globalTotalPages = response.total === null ? page + (response.hasNext ? 1 : 0) : Math.max(1, Math.ceil(response.total / PAGE_SIZE));
    APP_STATE.globalHasNext = response.hasNext ?? (page * PAGE_SIZE < response.total);
    renderGlobalProducts();
    return true;
  } catch (err) {
    if (sequence === globalSearchSequence) return showDatabaseUnavailable(err, 'global-products-grid');
  }
}

function changeGlobalPage(page) {
  fetchGlobalProducts(page);
  smoothScrollToTab('tab-global-search');
}

function renderGlobalProducts() {
  const container = document.getElementById('global-products-grid');
  if (!container) return;
  container.removeAttribute('aria-busy');
  const items = APP_STATE.globalProducts || [];
  const totalItems = APP_STATE.globalTotalItems ?? null;
  container.style.opacity = '1';
  container.innerHTML = items.length ? items.map(p => {
    const info = productPromo(p);
    const promo = [info.isPromo ? p.promo_type : '', info.discountText ? '折合 '+info.discountText : ''].filter(Boolean).join(' · ');
    const status = p.is_sold_out === true ? '最近採集時售罄' : p.is_available === false ? '最近採集時不可購買' : p.delivery_available === true ? '可購買' : '—';
    const order = String(p.order_action_url || '');
    const args = escapeHtml(JSON.stringify([String(p.store_uuid || p.store_id || ''), String(p.product_uuid || p.product_id), String(p.product_name), String(p.store_name), order, storeMapAddress(p)]));
    const orderArgs = escapeHtml(JSON.stringify([order,String(p.product_name),String(p.store_name)]));
    const reference = p.display_original_price > p.price ? '<div class="list-secondary">平台參考價 '+window.UBER_DATA_CONTRACT.unitMoney(p.display_original_price)+'</div>' : '';
    return '<tr>'+
      '<td class="deal-store">'+storeMapLink(p)+(p.rating_value?'<div class="list-secondary">評分 '+escapeHtml(String(p.rating_value))+'</div>':'')+'</td>'+
      '<td class="deal-product">'+escapeHtml(p.product_name)+'</td>'+
      '<td class="deal-prices '+(info.isPromo?'list-promo-price':'')+'">'+window.UBER_DATA_CONTRACT.unitMoney(info.displayPrice)+(info.totalQty>1?' /件':'')+'</td>'+
      '<td>'+escapeHtml(p.city||'—')+'</td>'+
      '<td>'+escapeHtml(formatListingDate(p.first_seen))+'</td>'+
      '<td>'+(promo?'<span class="list-promo-price">'+escapeHtml(promo)+'</span>':'—')+reference+(p.cart_promo_label?'<div class="list-secondary">另有滿額活動（不計入單品折扣）</div>':'')+'</td>'+
      '<td>'+escapeHtml(status)+'</td>'+
      '<td class="deal-actions"><button type="button" data-action="history" data-args="'+args+'" class="underline">走勢</button> <a href="'+escapeHtml(safeOrderUrl(order||'#'))+'" target="_blank" rel="noopener noreferrer" data-action="order" data-args="'+orderArgs+'">'+(p.delivery_available===true?'前往點餐':'查看菜單')+'</a></td></tr>';
  }).join('') : '<tr><td colspan="8" class="py-12 text-center">查無相符商品，請調整篩選條件。</td></tr>';
  renderPaginationComponent({
    containerId:'global-pagination', currentPage:items.length?(APP_STATE.globalPage||1):1,
    totalPages:items.length?(APP_STATE.globalTotalPages||1):0,
    totalItems:items.length?totalItems:0, pageSize:PAGE_SIZE,
    hasNextPage:items.length>0&&Boolean(APP_STATE.globalHasNext), onPageChange:'changeGlobalPage'
  });
}

 // -----------------------------------------------------------------------------
// 7. 事件監聽與排序控制器綁定
// -----------------------------------------------------------------------------
function bindSortControl(prefix, filter, reload) {
  const field = document.getElementById(prefix + '-sort-select');
  const direction = document.getElementById(prefix + '-sort-direction');
  if (!field || !direction) return;
  const special = () => ['promo_first', 'promo_only'].includes(field.value);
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
    apply();
    reload(1);
  });
  apply();
}

function initEventListeners() {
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

      if (!APP_STATE.loadedTabs.has(target)) {
        APP_STATE.loadedTabs.add(target);
        const loader = ({
          'tab-discounts': fetchDiscounts,
          'tab-stores': fetchNewStores,
          'tab-products': fetchNewProducts,
          'tab-promos': fetchPromotions,
          'tab-global-search': fetchGlobalProducts
        })[target];
        if (loader) {
          Promise.resolve(loader(1)).then(result => {
            if (result === false) APP_STATE.loadedTabs.delete(target);
          }).catch(err => {
            APP_STATE.loadedTabs.delete(target);
            console.error(err);
          });
        }
      }
    });
  });

  document.getElementById('stat-card-discount')?.addEventListener('click', () => switchTab('tab-discounts'));
  document.getElementById('stat-card-stores')?.addEventListener('click', () => {
    APP_STATE.filters.storeScope = 'new';
    APP_STATE.filters.storeSearch = '';
    APP_STATE.filters.storeCity = '全部';
    document.getElementById('store-scope-select').value = 'new';
    document.getElementById('store-search-input').value = '';
    document.getElementById('store-city-select').value = '全部';
    document.getElementById('new-stores-grid').innerHTML = '';
    document.getElementById('new-stores-empty').classList.add('hidden');
    document.getElementById('new-stores-counter').textContent = '讀取中…';
    APP_STATE.loadedTabs.delete('tab-stores');
    switchTab('tab-stores');
  });
  document.getElementById('stat-card-products')?.addEventListener('click', () => {
    APP_STATE.filters.productSearch = '';
    APP_STATE.filters.productDays = 7;
    APP_STATE.filters.productPrice = 'all';
    APP_STATE.filters.productPromo = 'all';
    document.getElementById('product-search-input').value = '';
    document.getElementById('product-days-select').value = '7';
    document.getElementById('product-price-select').value = 'all';
    document.getElementById('product-promo-select').value = 'all';
    document.getElementById('new-products-grid').innerHTML = '';
    document.getElementById('new-products-empty').classList.add('hidden');
    document.getElementById('new-products-counter').textContent = '讀取中…';
    APP_STATE.loadedTabs.delete('tab-products');
    switchTab('tab-products');
  });
  document.getElementById('stat-card-promos')?.addEventListener('click', () => switchTab('tab-promos'));

  // Tab 1 filters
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

  // Tab 2 filters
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
    document.getElementById('new-stores-grid').innerHTML = '';
    document.getElementById('new-stores-empty').classList.add('hidden');
    document.getElementById('new-stores-counter').textContent = '讀取中…';
    fetchNewStores(1);
  });

  // Tab 3 filters
  for (const [id, key] of [['product-days-select','productDays'], ['product-price-select','productPrice'], ['product-promo-select','productPromo']]) {
    document.getElementById(id)?.addEventListener('change', e => {
      APP_STATE.filters[key] = key === 'productDays' ? Number(e.target.value) : e.target.value;
      fetchNewProducts(1);
    });
  }
  bindSortControl('product', 'productSort', fetchNewProducts);
  document.getElementById('product-search-input')?.addEventListener('input', debounce(e => {
    APP_STATE.filters.productSearch = e.target.value;
    fetchNewProducts(1);
  }, 150));

  // Tab 4 filters
  document.getElementById('promo-search-input')?.addEventListener('input', debounce(e => {
    APP_STATE.filters.promoSearch = e.target.value;
    fetchPromotions(1);
  }, 150));
  document.getElementById('promo-type-select')?.addEventListener('change', e => {
    APP_STATE.filters.promoType = e.target.value;
    fetchPromotions(1);
  });
  bindSortControl('promo', 'promoSort', fetchPromotions);

  // Tab 5 filters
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
  for (const [id,key] of [['global-days-select','globalDays'],['global-price-select','globalPrice'],['global-promo-select','globalPromo']]) {
    document.getElementById(id)?.addEventListener('change', e => {
      APP_STATE.filters[key] = key === 'globalDays' ? Number(e.target.value) : e.target.value;
      fetchGlobalProducts(1);
    });
  }
  bindSortControl('global', 'globalSort', fetchGlobalProducts);
  document.getElementById('global-city-select')?.addEventListener('change', e => {
    APP_STATE.filters.globalCity = e.target.value;
    fetchGlobalProducts(1);
  });

  // A full-page refresh always opens the latest published immutable DB.
  // Never leave an old batch timestamp visible during refresh or BFCache restore.
  const clearUpdateTime = () => {
    const el = document.getElementById('batch-time-text');
    if (el) el.textContent = '讀取中…';
  };
  document.getElementById('btn-refresh')?.addEventListener('click', () => {
    clearUpdateTime();
    window.location.reload();
  });
  window.addEventListener('pagehide', clearUpdateTime);
  window.addEventListener('pageshow', event => {
    if (!event.persisted) return;
    clearUpdateTime();
    window.location.reload();
  });

  // Modal close handlers
  document.addEventListener('keydown', e => {
    if (e.key === 'Escape') hidePriceHistoryModal();
  });
  document.getElementById('modal-close-btn')?.addEventListener('click', hidePriceHistoryModal);
  document.getElementById('price-history-modal')?.addEventListener('click', e => {
    if (e.target.id === 'price-history-modal') hidePriceHistoryModal();
  });
}

// Dataset text is data, never executable HTML event-handler code.
document.addEventListener('click', event => {
  const element = event.target.closest('[data-action][data-args]');
  if (!element) return;
  try {
    const args = JSON.parse(element.dataset.args);
    if (element.dataset.action === 'history') showPriceHistoryModal(...args);
    else if (element.dataset.action === 'order') openUberEatsOrder(event, ...args);
  } catch (error) {
    console.error('Invalid action data', error);
  }
});
