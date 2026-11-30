/**
 * FoodRadar - 價格走勢圖彈窗 (Chart.js + HF SQLite 60-day history)
 */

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

  if (window.UBER_RADAR_CONFIG?.ENABLE_SQLITE && (storeUuid || productId)) {
    try {
      const client = await getCatalogClient();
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
      showToast('歷史資料載入失敗', '歷史資料暫時無法載入，請稍後重試。', 'alert-triangle', 5000);
      modal.classList.add('hidden');
      modal.classList.remove('flex');
      return;
    }
  }

  if (sequence !== priceHistorySequence) return;

  if (history.length === 0) {
    const found = [
      APP_STATE.discounts,
      APP_STATE.filteredPromotions,
      APP_STATE.filteredProducts,
      APP_STATE.allProducts,
      APP_STATE.globalProducts
    ].flat().find(x => x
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

  const uniqueHistory = new Map();
  for (const observation of history) {
    const timestamp = String(observation.crawled_time || '');
    const prior = uniqueHistory.get(timestamp);
    if (!prior || (prior.unit_only && !observation.unit_only)) {
      uniqueHistory.set(timestamp, observation);
    }
  }

  const historyCutoff = Date.now() - 60 * 86400000;
  history = [...uniqueHistory.values()].filter(h => {
    const value = String(h.crawled_time || '');
    if (value === '最新') return true;
    const at = /^\d{14}$/.test(value)
      ? Date.parse(value.slice(0, 4) + '-' + value.slice(4, 6) + '-' + value.slice(6, 8) + 'T' + value.slice(8, 10) + ':' + value.slice(10, 12) + ':' + value.slice(12, 14) + '+08:00')
      : Date.parse(value);
    return Number.isFinite(at) && at >= historyCutoff;
  }).sort((a, b) => String(a.crawled_time).localeCompare(String(b.crawled_time)));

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

  const dayKey = value => formatBatchDate(value).slice(0, 10).replaceAll('/', '-');
  const dayKeys = history.map(h => dayKey(h.crawled_time));
  const uniqueDays = [...new Set(dayKeys)];
  const labelInterval = Math.max(1, Math.ceil(uniqueDays.length / 9));
  const labels = history.map(h => h.crawled_time);
  const prices = history.map(h => Number(h.eff_price));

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
