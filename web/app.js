/**
 * FoodRadar - 前端分析儀表板核心互動邏輯
 * 資料唯一來源：Hugging Face 壓縮 SQLite (compact-web-v2 + sql.js-httpvfs)
 */

const PAGE_SIZE = 50;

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
  locationFilter: {
    latitude: null,
    longitude: null,
    radiusKm: 5,
    enabled: false
  },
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
    globalSort: 'price_asc'
  }
};

// -----------------------------------------------------------------------------
// 0. 版本追蹤與即時發佈自動偵測
// -----------------------------------------------------------------------------
let CURRENT_VERSION = null;
let RELEASE_AVAILABLE = false;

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

    if (CURRENT_VERSION && info.version !== CURRENT_VERSION && !RELEASE_AVAILABLE) {
      RELEASE_AVAILABLE = true;
      const refreshButton = document.getElementById('btn-refresh');
      if (refreshButton) {
        refreshButton.dataset.newRelease = 'true';
        refreshButton.title = '網站有新版，點擊載入';
        const label = refreshButton.querySelector('span');
        if (label) label.textContent = '載入新版';
      }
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
// 1. SQLite Catalog 客戶端與首頁載入
// -----------------------------------------------------------------------------
let CATALOG_CLIENT = null;
let storeSearchSequence = 0;
let discountsSearchSequence = 0;
let newProductsSearchSequence = 0;
let promotionsRequestSequence = 0;
let globalSearchSequence = 0;

async function getCatalogClient() {
  if (!CATALOG_CLIENT) {
    CATALOG_CLIENT = await import('./sqlite-catalog.js?_t=' + (window.__APP_LOAD_TIME__ || 'v2'));
  }
  return CATALOG_CLIENT;
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', bootstrap);
} else {
  bootstrap();
}

async function bootstrap() {
  initTheme();
  initEventListeners();
  startVersionWatcher();
  await loadDashboardData();
  if (window.lucide) lucide.createIcons();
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
    APP_STATE.loadedTabs = new Set(['tab-discounts']);
    const [meta, summary] = await Promise.all([client.metadata(), client.fastSummary()]);
    const discountRequest = fetchDiscounts(1);
    APP_STATE.discountsTotal = await client.discountCount({
      keyword: APP_STATE.filters.discountSearch.trim(),
      minDiscount: APP_STATE.filters.discountMinPct,
      minSavings: APP_STATE.filters.discountMinSavings,
      location: APP_STATE.locationFilter
    });
    updateStatsUI({
      latest_batch: meta.latest_batch,
      latest_batch_formatted: meta.latest_processed_at || formatBatchDate(meta.latest_batch),
      active_products: Number(meta.published_searchable_products || meta.active_products || 0),
      current_verified_products: Number(meta.current_verified_products || 0),
      active_comparable_products: Number(meta.active_comparable_products || 0),
      seven_day_reference_products: Number(meta.seven_day_reference_products || 0),
      seven_day_verified_dates: meta.seven_day_verified_dates || [],
      seven_day_history_incomplete: Boolean(meta.seven_day_history_incomplete),
      active_platform_promotions: Number(meta.active_platform_promotions || 0),
      total_monitored_stores: Number(meta.source_counts?.stores || 0),
      total_monitored_products: Number(meta.source_counts?.products || 0),
      big_discounts_count: Number(APP_STATE.discountsTotal || 0),
      new_stores_count: Number(summary.stores || 0),
      new_products_count: Number(summary.newProducts || 0),
      promotions_count: Number(summary.promotions || 0),
      max_savings_twd: Number(summary.maxSavings || 0)
    });
    if (await discountRequest === false) return false;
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

function updateStatsUI(stats) {
  APP_STATE.stats = stats;
  document.getElementById('batch-time-text').textContent = formatDisplayBatchTime(stats.latest_batch_formatted || stats.latest_batch);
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
      sort: discountSort,
      location: APP_STATE.locationFilter
    });
    if (requestId !== discountsSearchSequence) return;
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
function renderDiscountCard(item) {
  const orderUrl=item.order_action_url||'#';
  const oldDate=swissReferenceDate(item);
  const currentDate=swissShortDate(item.discount_started_at);
  const discount=Number(item.discount_pct).toLocaleString('zh-TW',{maximumFractionDigits:1});
  const money=window.UBER_DATA_CONTRACT.unitMoney;
  return `
    <tr class="swiss-deal-row">
      <td class="deal-store">${escapeHtml(item.store_name)}</td>
      <td class="deal-product">${escapeHtml(item.product_name)}</td>
      <td class="deal-prices">
        <span class="deal-price-before">${money(item.original_price)}${oldDate ? ` (${oldDate})` : ''}</span>
        <span class="deal-price-arrow">→</span>
        <span class="deal-price-after">${money(item.current_price)}</span>${currentDate ? ` <span class="deal-date-after">(${currentDate})</span>` : ''}
      </td>
      <td class="deal-discount">−${discount}%</td>
      <td class="deal-saving">${money(item.savings_amount)}</td>
      <td class="deal-actions">
        <button type="button" data-action="history" data-args='${escapeHtml(JSON.stringify([item.store_uuid || item.store_id || '', item.product_uuid || item.product_id,item.product_name,item.store_name,orderUrl]))}'>價格歷史</button>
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
      sort: storeSort,
      location: APP_STATE.locationFilter
    });
    if (sequence !== storeSearchSequence) return;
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
    <td class="deal-product">${escapeHtml(store.store_name)}</td>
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
      sort: productSort,
      location: APP_STATE.locationFilter
    });
    if (requestId !== newProductsSearchSequence) return;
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
    <td class="deal-store">${escapeHtml(prod.store_name)}</td>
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
  const requestId = ++promotionsRequestSequence;
  const counter = document.getElementById('promos-counter');
  if (counter) {
    counter.textContent = '載入中...';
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
      sort: promoSort,
      location: APP_STATE.locationFilter
    });
    if (requestId !== promotionsRequestSequence) return;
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
    <td class="deal-store">${escapeHtml(p.store_name)}</td>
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
  const sequence = ++globalSearchSequence;
  APP_STATE.globalPage = page;
  const sortMode = APP_STATE.filters.globalSort || 'price_asc';
  const rawSearch = (APP_STATE.filters.globalSearch || '').trim();
  const cityFilter = APP_STATE.filters.globalCity || '全部';

  try {
    const client = await getCatalogClient();
    renderGlobalLoadingState(rawSearch || cityFilter);
    const updateExactCount = total => {
      if (sequence !== globalSearchSequence || APP_STATE.globalPage !== page) return;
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
      sort: sortMode,
      location: APP_STATE.locationFilter,
      onCount: updateExactCount,
      shouldCount: () => sequence === globalSearchSequence
    });
    if (sequence !== globalSearchSequence) return;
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
    container.innerHTML = `
      <div class="col-span-1 md:col-span-2 lg:col-span-3 py-16 text-center">
        <div class="w-16 h-16 rounded-full bg-slate-100 dark:bg-slate-800 flex items-center justify-center text-slate-400 mx-auto mb-3">
          <i data-lucide="search-x" class="w-8 h-8"></i>
        </div>
        <h3 class="text-base font-bold text-slate-800 dark:text-slate-200">查無相符商品</h3>
        <p class="text-xs text-slate-500 dark:text-slate-400 mt-1">請嘗試縮短關鍵字、切換縣市為「全台灣」或選擇不同排序條件</p>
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

  container.innerHTML = items.map(p => {
    const promoInfo = productPromo(p);
    const hasPromo = promoInfo.isPromo;
    const hasQtyPromo = promoInfo.totalQty > 1;
    const unitPrice = promoInfo.displayPrice;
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
            ${p.delivery_available === true ? '下單' : '查看菜單'} <i data-lucide="arrow-up-right" class="w-3.5 h-3.5"></i>
          </a>
        </div>
      </div>
    `;
  }).join('');

  renderPaginationComponent({
    containerId: 'global-pagination',
    currentPage: page,
    totalPages,
    totalItems,
    pageSize: PAGE_SIZE,
    hasNextPage,
    onPageChange: 'changeGlobalPage'
  });

  lucide.createIcons();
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
    document.getElementById('new-stores-counter').textContent = '載入中...';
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
    document.getElementById('new-products-counter').textContent = '載入中...';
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
    document.getElementById('new-stores-counter').textContent = '載入中...';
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
  bindSortControl('global', 'globalSort', fetchGlobalProducts);
  document.getElementById('global-city-select')?.addEventListener('change', e => {
    APP_STATE.filters.globalCity = e.target.value;
    fetchGlobalProducts(1);
  });

  // Refresh button
  document.getElementById('btn-refresh')?.addEventListener('click', async () => {
    if (RELEASE_AVAILABLE) {
      window.location.reload();
      return;
    }
    const icon = document.getElementById('refresh-icon');
    icon?.classList.add('animate-spin');
    try {
      const client = await getCatalogClient();
      await client.refreshCatalog();
      const result = await loadDashboardData();
      if (result === false) throw new Error('Unable to refresh verified catalog');
      const current = APP_STATE.currentTab;
      const loader = ({
        'tab-stores': fetchNewStores,
        'tab-products': fetchNewProducts,
        'tab-promos': fetchPromotions,
        'tab-global-search': fetchGlobalProducts
      })[current];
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
