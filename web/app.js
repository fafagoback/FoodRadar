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
    discountCategory: '全部',
    discountSearch: '',

    storeSearch: '',
    storeScope: 'new',
    storeCity: '全部',
    storeSort: 'new_desc',

    productSearch: '',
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
    ? '查詢範圍太廣，請增加關鍵字或縮小地區；網站不會為此下載大量資料。'
    : '資料暫時無法載入，請稍後重新查詢。';
  for (const id of gridId ? [gridId] : ['discounts-grid', 'new-stores-grid', 'new-products-grid', 'promos-grid', 'global-products-grid']) {
    const el = document.getElementById(id);
    if (el) {
      el.style.opacity = '1';
      el.innerHTML = '';
      const hint = document.createElement('p');
      hint.className = 'col-span-full py-12 text-center';
      hint.textContent = message;
      el.append(hint);
    }
  }
  if (!gridId) {
    updateStatsUI({ latest_batch_formatted: '資料庫載入失敗', intelligence_unavailable: true });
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
      category: APP_STATE.filters.discountCategory,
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
  const { discountMinPct, discountMinSavings, discountSort, discountCategory, discountSearch } = APP_STATE.filters;
  try {
    const client = await getCatalogClient();
    const response = await client.searchProductsPage({
      kind: 'discounts',
      page,
      keyword: discountSearch.trim(),
      category: discountCategory,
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

function renderDiscounts() {
  const container = document.getElementById('discounts-grid');
  const emptyView = document.getElementById('discounts-empty');
  const items = APP_STATE.discounts || [];
  const page = APP_STATE.discountsPage || 1;
  const unknownTotal = APP_STATE.discountsTotal == null;
  const total = APP_STATE.discountsTotal ?? items.length;
  const totalPages = unknownTotal ? page + (APP_STATE.discountsHasNext ? 1 : 0) : (Math.ceil(total / PAGE_SIZE) || 1);

  const statMaxSavingsEl = document.getElementById('stat-max-savings');
  if (statMaxSavingsEl && items.length > 0) {
    const maxSavings = Number(APP_STATE.stats?.max_savings_twd || 0);
    statMaxSavingsEl.textContent = maxSavings > 0 ? `現省最高 $${Math.round(maxSavings)}` : '尚無同批次統計';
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
  container.innerHTML = items.map(item => {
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
              <span class="inline-flex shrink-0 items-center rounded-full bg-red-600 px-3 py-1.5 text-sm font-black text-white whitespace-nowrap">↓${Number(item.discount_pct).toLocaleString('zh-TW', { maximumFractionDigits: 1 })}%</span>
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
    totalPages,
    totalItems: unknownTotal ? null : total,
    hasNextPage: APP_STATE.discountsHasNext || false,
    pageSize: PAGE_SIZE,
    onPageChange: 'changeDiscountsPage'
  });

  lucide.createIcons();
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

function renderNewStores() {
  const container = document.getElementById('new-stores-grid');
  const emptyView = document.getElementById('new-stores-empty');
  const items = APP_STATE.filteredStores || [];
  const page = APP_STATE.storesPage || 1;
  const unknownTotal = APP_STATE.storesTotal == null;
  const total = APP_STATE.storesTotal ?? items.length;
  const totalPages = unknownTotal ? page + (APP_STATE.storesHasNext ? 1 : 0) : (Math.ceil(total / PAGE_SIZE) || 1);

  const counterEl = document.getElementById('new-stores-counter');
  if (counterEl) {
    counterEl.textContent = unknownTotal
      ? `至少 ${((page - 1) * PAGE_SIZE + items.length).toLocaleString()} 間店家`
      : `${total.toLocaleString()} 間店家`;
  }

  if (total === 0) {
    container.innerHTML = '';
    emptyView.classList.remove('hidden');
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
  container.innerHTML = items.map(store => {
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
    totalPages,
    totalItems: unknownTotal ? null : total,
    hasNextPage: APP_STATE.storesHasNext || false,
    pageSize: PAGE_SIZE,
    onPageChange: 'changeStoresPage'
  });

  lucide.createIcons();
}

// -----------------------------------------------------------------------------
// 4. TAB 3: 老店新菜推薦
// -----------------------------------------------------------------------------
async function fetchNewProducts(page = 1) {
  const requestId = ++newProductsSearchSequence;
  APP_STATE.productsPage = page;
  const { productSearch, productSort } = APP_STATE.filters;
  try {
    const client = await getCatalogClient();
    const result = await client.searchProductsPage({
      kind: 'newProducts',
      page,
      keyword: productSearch.trim(),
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

function renderNewProducts() {
  const container = document.getElementById('new-products-grid');
  const emptyView = document.getElementById('new-products-empty');
  const items = APP_STATE.filteredProducts || [];
  const page = APP_STATE.productsPage || 1;
  const unknownTotal = APP_STATE.productsTotal == null;
  const total = APP_STATE.productsTotal ?? items.length;
  const totalPages = unknownTotal ? page + (APP_STATE.productsHasNext ? 1 : 0) : (Math.ceil(total / PAGE_SIZE) || 1);

  const counterEl = document.getElementById('new-products-counter');
  if (counterEl) {
    counterEl.textContent = unknownTotal
      ? `至少 ${((page - 1) * PAGE_SIZE + items.length).toLocaleString()} 道新品`
      : `${total.toLocaleString()} 道新品`;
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
  container.innerHTML = items.map(prod => {
    const promoInfo = productPromo(prod);
    const hasPromo = promoInfo.isPromo;
    const hasQtyPromo = promoInfo.totalQty > 1;
    const unitPrice = promoInfo.displayPrice;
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

          <div class="mt-2 space-y-1.5 text-xs font-normal leading-5 text-slate-500 dark:text-slate-400">
            <div class="flex items-center gap-1.5">
              <i data-lucide="store" class="w-3.5 h-3.5 shrink-0"></i>
              <span class="truncate">${escapeHtml(prod.store_name)}</span>
            </div>
            <div class="flex items-center gap-1.5">
              <i data-lucide="calendar-days" class="w-3.5 h-3.5 shrink-0"></i>
              <span>商品上架日期：${escapeHtml(formatListingDate(prod.listing_started_at || prod.first_seen))}</span>
            </div>
            <div class="flex items-center gap-1.5">
              <i data-lucide="calendar-days" class="w-3.5 h-3.5 shrink-0"></i>
              <span>店家首次發現日期：${escapeHtml(formatListingDate(prod.store_first_seen))}</span>
            </div>
          </div>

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
    totalPages,
    totalItems: unknownTotal ? null : total,
    hasNextPage: APP_STATE.productsHasNext || false,
    pageSize: PAGE_SIZE,
    onPageChange: 'changeProductsPage'
  });

  lucide.createIcons();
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

function renderPromotions() {
  const container = document.getElementById('promos-grid');
  const emptyView = document.getElementById('promos-empty');
  const items = APP_STATE.filteredPromotions || [];
  const page = APP_STATE.promosPage || 1;
  const unknownTotal = APP_STATE.promosTotal == null;
  const total = APP_STATE.promosTotal ?? items.length;
  const totalPages = unknownTotal ? page + (APP_STATE.promosHasNext ? 1 : 0) : (Math.ceil(total / PAGE_SIZE) || 1);

  const counterEl = document.getElementById('promos-counter');
  if (counterEl) {
    counterEl.textContent = unknownTotal
      ? `至少 ${((page - 1) * PAGE_SIZE + items.length).toLocaleString()} 筆特惠`
      : `${total.toLocaleString()} 筆特惠`;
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
  container.innerHTML = items.map(p => {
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
    totalPages,
    totalItems: unknownTotal ? null : total,
    hasNextPage: APP_STATE.promosHasNext || false,
    pageSize: PAGE_SIZE,
    onPageChange: 'changePromosPage'
  });

  lucide.createIcons();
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
    document.getElementById('product-search-input').value = '';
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
