# FoodRadar serving SQLite: compact-web-v2 inside overlay v9

The production serving file pointed to by `DB/current.json` (`format = "foodradar-relational-overlay-v9"`, `inventory_source = "compact-web-v2"`) keeps all website-facing data in one read-only SQLite container (~2.75–3.58 MB depending on active SKU count; size is a measurement, not a hard limit or release gate) while leaving the canonical 60-day `State/current/` checkpoint untouched:

- `relational_frontend_index` (`key='shops'`, `v=3`): flat LEB128/ZigZag-delta columnar browse & search index for all stores (preserving exact `total_menu_items` and cumulative counts) and active searchable products sorted by `(category, product_name)` per store, with sparse discount/savings/promo maps and compact store URL suffixes.
- `dictionary`: adaptive CJK 1-byte/2-byte + front-coded `product_name`, `category`, and cross-chunk `shared_descs` dictionaries plus batch metadata (`__cjk`, `__crawl_batches`, `__batch_keys`, `__metadata`).
- `uuid_chunks`: 122-bit packed RFC4122 UUIDs shared across `shop_chunks`.
- `shop_chunks` & `history_chunks`: cross-store Zstd-22 compressed columnar product detail (with sequential unique UUID elision, split-exception columns, and lossless field derivations) and 60-day verified price history chunks (with per-shop batch mask deduplication), ordered with `>=30%` 7-day deal stores in Chunk 1 for single-chunk homepage loading.
- `relational_stores` & `relational_prices`: SQL store identities and deduplicated active price terms without redundant autoindexes.
- `relational_products` and `relational_store_products` are not persisted on the public website DB.

The production pipeline does not build separate experimental database copies. It produces and publishes only its serving SQLite using the established `compact-web-v2` implementation. No future crawl or publish is blocked by a DB megabyte threshold.

The browser reader (`web/sqlite-catalog.js`) remains backward-compatible with legacy overlay-v9, `compact-web-v2` v2, and `compact-web-v2` v3 serving files.
