/**
 * FoodRadar - 共用 UI、分頁、主題、日期格式與下單跳轉工具
 */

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

  if (currentPage > 1) {
    html += `<button onclick="${onPageChange}(1)" class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 hover:bg-slate-100 dark:hover:bg-slate-800 text-slate-600 dark:text-slate-300 font-medium transition-colors">首頁</button>`;
    html += `<button onclick="${onPageChange}(${currentPage - 1})" class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 hover:bg-slate-100 dark:hover:bg-slate-800 text-slate-600 dark:text-slate-300 font-medium transition-colors">上一頁</button>`;
  } else {
    html += `<button disabled class="px-2.5 py-1 rounded-lg border border-slate-100 dark:border-slate-800 text-slate-300 dark:text-slate-700 cursor-not-allowed">上一頁</button>`;
  }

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

  if (canGoNext) {
    html += `<button onclick="${onPageChange}(${currentPage + 1})" class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 hover:bg-slate-100 dark:hover:bg-slate-800 text-slate-600 dark:text-slate-300 font-medium transition-colors">下一頁</button>`;
    if (totalPages && totalPages > 1) {
      html += `<button onclick="${onPageChange}(${totalPages})" class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 hover:bg-slate-100 dark:hover:bg-slate-800 text-slate-600 dark:text-slate-300 font-medium transition-colors">末頁</button>`;
    }
  } else {
    html += `<button disabled class="px-2.5 py-1 rounded-lg border border-slate-100 dark:border-slate-800 text-slate-300 dark:text-slate-700 cursor-not-allowed">下一頁</button>`;
  }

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

function switchTab(targetId) {
  const btn = document.querySelector(`.nav-tab[data-target="${targetId}"]`);
  if (btn) btn.click();
}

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
  if (/^\d{14}$/.test(raw)) return raw.slice(0, 4) + '/' + raw.slice(4, 6) + '/' + raw.slice(6, 8);
  if (/^\d{4}-\d{2}-\d{2}(?:$|[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?$)/.test(raw)) return raw.slice(0, 10).replace(/-/g, '/');
  const date = new Date(raw);
  if (!Number.isFinite(date.getTime())) return '日期未記錄';
  const parts = Object.fromEntries(new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Asia/Taipei', year: 'numeric', month: '2-digit', day: '2-digit'
  }).formatToParts(date).map(p => [p.type, p.value]));
  return parts.year + '/' + parts.month + '/' + parts.day;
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

function safeOrderUrl(value) {
  try {
    const url = new URL(String(value || '').replace(/&amp;/g, '&'));
    return url.protocol === 'https:' && ['www.ubereats.com', 'ubereats.com'].includes(url.hostname)
      && !url.username && !url.password ? url.href : '#';
  } catch {
    return '#';
  }
}

async function openUberEatsOrder(event, url, productName = '', storeName = '') {
  if (event) {
    event.preventDefault();
    event.stopPropagation();
  }

  let targetUrl = safeOrderUrl(url);
  if (!targetUrl || targetUrl === '#') {
    const query = (storeName || productName || '').trim();
    targetUrl = query
      ? `https://www.ubereats.com/tw/search?q=${encodeURIComponent(query)}`
      : 'https://www.ubereats.com/tw';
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
        '正在前往 Uber Eats 店家',
        `已為您在新分頁開啟店家，請於菜單中選購「${cleanName}」`,
        'external',
        3500
      );
    }
  } else {
    showToast('前往 Uber Eats', '已為您在新分頁開啟 Uber Eats 店家網頁！', 'external', 3000);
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
