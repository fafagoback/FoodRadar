"""Apply the canonical FR fresh-document lifecycle to FRT's pinned web overlay.

Only build-time composition. No extra browser cache, runtime loader or request.
"""
import re
from pathlib import Path


def apply_fresh_dashboard(web, canonical_app):
    web = Path(web)
    app = web / "app.js"
    s = app.read_text(encoding="utf-8")
    start = canonical_app.index("// Shared fresh-document lifecycle")
    end = canonical_app.index("// End shared fresh-document lifecycle.", start) + len("// End shared fresh-document lifecycle.")
    block = canonical_app[start:end] + "\n\n"
    start = s.index("// Per-tab session cache")
    end = s.index("async function bootstrap()", start)
    s = s[:start] + block + s[end:]
    # The historical FR app also has an unused SINGLE_POINT bootstrap branch.
    # Strip that obsolete branch instead of carrying two initializers forward.
    start = s.index("async function bootstrap()")
    end = s.index("if (document.readyState", start)
    s = s[:start] + """async function bootstrap() {
  if (window.__FR_ENTRY_READY__ && !await window.__FR_ENTRY_READY__) return;
  initTheme();
  initEventListeners();
  initFRTLocation();
  if (frtHasLocation() && !window.FRT_DATA_PENDING) {
    const ok=await startDashboard();
    if(ok===true && !window.__FR_LAST_LOAD_ERROR__) frtShowDataNotice(null);
  }
  if(window.lucide) lucide.createIcons();
}

""" + s[end:]
    start = s.index("  if (hasDashboardSnapshot()) {")
    end = s.index("  const message = /查詢範圍過大/", start)
    s = s[:start] + s[end:]
    s = re.sub(r"^.*(?:rememberDashboard\(\);|rememberRenderedView\('tab-[^']+'\);|rememberActiveView\(\);|writeDashboardSnapshot\(\);)\n", "", s, flags=re.M)
    s = s.replace("  // Explicit user action is the only full-page refresh. A fresh document\n  // opens the latest immutable DB; the session snapshot paints immediately.", "  // A full-page refresh always opens the latest published immutable DB.")
    s = s.replace("  if (!hasDashboardSnapshot()) frtShowDataNotice('error', error);", "  if (!gridId) frtShowDataNotice('error', error);")
    s = s.replace("      el.style.opacity = '1';\n      el.innerHTML = '';", "      el.style.opacity = '1';\n      el.removeAttribute('aria-busy');\n      const tab=Object.keys(DASHBOARD_VIEWS).find(t=>DASHBOARD_VIEWS[t]+'-grid'===id);\n      if(tab)APP_STATE.loadedTabs.delete(tab);\n      el.innerHTML = '';")
    for name, tab in (("fetchDiscounts","tab-discounts"),("fetchNewStores","tab-stores"),("fetchNewProducts","tab-products"),("fetchPromotions","tab-promos"),("fetchGlobalProducts","tab-global-search")):
        s, n = re.subn(r"(async function " + name + r"\(page = 1[^\n]*\) \{\n)", lambda m: m[0] + "  setViewLoading('" + tab + "');\n", s)
        if n != 1:
            raise ValueError("FRT loader changed: " + name)
    s = re.sub(r"^\s*renderGlobalLoadingState\(rawSearch \|\| cityFilter\);\n", "", s, flags=re.M)
    start = s.index("function renderGlobalLoadingState(")
    end = s.index("function renderGlobalProducts()", start)
    s = s[:start] + s[end:]
    s = s.replace("  const container = document.getElementById(gridId);\n  const emptyView", "  const container = document.getElementById(gridId);\n  container?.removeAttribute('aria-busy');\n  const emptyView")
    s = s.replace("function renderGlobalProducts() {\n  const container = document.getElementById('global-products-grid');\n  if (!container) return;", "function renderGlobalProducts() {\n  const container = document.getElementById('global-products-grid');\n  if (!container) return;\n  container.removeAttribute('aria-busy');")
    s = s.replace("'載入中...'", "'讀取中…'")
    for obsolete in ("hasDashboardSnapshot", "restoreDashboardSnapshot", "DASHBOARD_SNAPSHOT", "__FR_RESTORE_SQLITE_META__", "rememberRenderedView", "automaticPageRestore", "frtExplicitSearch"):
        if obsolete in s:
            raise ValueError("Legacy lifecycle remains: " + obsolete)
    app.write_text(s, encoding="utf-8")
    html = web / "index.html"
    html.write_text(html.read_text(encoding="utf-8").replace("載入中...", "讀取中…").replace("讀取中...", "讀取中…"), encoding="utf-8")
