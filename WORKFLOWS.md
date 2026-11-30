# FoodRadar 正式資料與部署流程

正式流程僅保留三個 GitHub Actions Workflow，避免重複抓取、並發競態或過時部署。

| 名稱 | 檔案 | 觸發時機 | 職責與產出 |
|---|---|---|---|
| FoodRadar 01｜資料爬取與更新 | `.github/workflows/crawl.yml` | 每天臺灣時間 06:30、18:30（UTC `30 10,22 * * *`）；人工 `workflow_dispatch`（`crawl` / `replay` / `rebuild_db` / `verify`） | 15 台爬蟲工作機共用 SB 任務池 → 故障接手 → 第 16 台 `stream_ingest.py` 上傳 HF Raw → 第 00 台驗證來源並建立 DB 任務池 → 15 台 DB 工作機平行更新 Store State → 第 17 台彙整 State、透過 `compact-web-v2` 製作單一唯讀 SQLite（沿用既有 Compact Web V2；不設容量硬性上限），發布至 HF `DB/current.json` → 呼叫 02 → 呼叫 03 → `final_gate` 嚴格檢查 |
| FoodRadar 02｜網站部署 | `.github/workflows/pages.yml` | 由 01 `workflow_call`（附 `expected_batch`）、`push` 至 `main` 前端相關路徑、人工 `workflow_dispatch` | 編譯 `sql.js-httpvfs` 與 `fzstd`/`@msgpack/msgpack` 前端 bundle → 執行 `configure_sqlite_site.py --pointer DB/current.json` → 讀取 HF `DB/current.json` 並核對 `expected_batch` → `build_sqlite_site_version.py` → 部署至 GitHub Pages |
| FoodRadar 03｜儲存空間清理 | `.github/workflows/fr-retention.yml` | 01 結尾 `workflow_call`（`required_cleanup: true`）、每日備援排程（UTC `0 19 * * *`）、人工 `workflow_dispatch` | 使用精簡依賴 `requirements-retention.txt`（僅 `huggingface_hub` / `msgpack` / `zstandard`）→ 清理舊 GitHub Artifacts、未被指標引用的舊 SQLite previews，及超過 60 天的 HF Raw 並 squash 歷史 |

## 核心原則與資料邊界

- **正式網頁唯一資料來源**：GitHub Pages 僅含靜態網頁（`web/index.html`、`web/app-*.js`、`web/app.js`、`web/sqlite-catalog.js`、`web/sqlite-storage.js`）與 SQLite WASM，透過 HTTP Range/CORS 直接唯讀查詢 Hugging Face `DB/current.json` 指向的 `compact-web-v2` SQLite；不含任何業務資料複本、Turso 連線或靜態 JSON 備援。
- **DB 容量原則**：維持已投入正式使用的 Compact Web V2 編碼，未來資料增加可正常增長；DB 容量只記錄為指標，不是爬蟲、驗證、發布或網站部署的通過門檻。不再自動執行容量壓縮實驗；必要的資料完整性、SQLite 可讀性、批次一致性驗證仍保留。\n- **60 天保存規則**：FR 的 HF Raw 及 DB 原生價格觀測滾動保存 60 天；超過 60 天之 Raw 與過期價格序列在 01/03 清理，僅保留可恢復的 `State/current` checkpoint、最新商品狀態及批次完整性憑證。
- **批次一致性保護**：01 第 17 台發布並啟用 `DB/current.json` 後將 `published_batch` 傳給 02 的 `expected_batch`；02 部署前若收到 `expected_batch`，必須核對 `DB/current.json` 與該批次一致才允許發布。
- **安全與權限邊界**：01 `db_plan` 驗證同一次 `run_id` / `sha` 來源憑證後才派工 DB；`final_gate` 嚴格檢查必要階段全數 `success`，任何失敗或被跳過即標紅。
- **歷史相容模組**：`src/state_checkpoint.py` 內 `DIRECT_LAYOUT_CONTRACTS` 所涵蓋的既有契約檔案不可任意改動，以免觸發既有 HF checkpoint 契約不符而強制全量重建。
