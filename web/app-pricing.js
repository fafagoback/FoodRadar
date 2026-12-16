/**
 * FoodRadar - 價格驗證、促銷辨識與排序規則
 */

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
    buyQty: null,
    freeQty: null,
    isPromo: verified && discount > 0,
    discountText: discount > 0 ? `折扣率 ${discount.toFixed(2)}%` : '',
    rawPrice: p.price,
  };
}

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

function isAnyPromotion(p) {
  return isPlatformPromotion(p) || isVerifiedPriceDeal(p);
}

function displayUnitPrice(p) {
  return p.price_evidence_status === 'VERIFIED_MENU'
    ? Number(p.effective_price || p.eff_price || 0)
    : 0;
}

function productIdentity(p) {
  return `${p.store_uuid || p.store_id}\u001f${p.product_uuid || p.product_id}`;
}

function matchesProductKeyword(item, query) {
  const haystack = [item.product_name, item.store_name, item.category_name]
    .map(value => String(value || '').normalize('NFKC').toLocaleLowerCase()).join(' ');
  return String(query || '').trim().normalize('NFKC').toLocaleLowerCase()
    .split(/\s+/).filter(Boolean).every(token => haystack.includes(token));
}
