# FoodRadar serving SQLite: compact-web-v2 inside overlay v9

The production serving file pointed to by `DB/current.json` (`format = "foodradar-relational-overlay-v9"`, `inventory_source = "compact-web-v2"`) keeps all website-facing data in one read-only SQLite container (5.91 MB for the verified 2026-11-30 batch; size is a measurement, not a hard limit or release gate) while leaving the canonical 60-day `State/current/` checkpoint untouched:

- `relational_frontend_index` (`key='shops'`): columnar browse & search index for all stores (preserving exact `total_menu_items` and cumulative counts) and active searchable products, with pre-indexed verified unit prices and discount percentages for zero-query global sorting.
- `dictionary`: byte-level UTF-8 front-coded `product_name` and `category` dictionaries plus batch metadata.
- `shop_chunks` & `history_chunks`: cross-store Zstd-22 compressed columnar product detail and 60-day verified price history chunks, ordered with `>=30%` 7-day deal stores in Chunk 1 for single-chunk homepage loading.
- `relational_stores` & `relational_prices`: SQL store identities and deduplicated active price terms.
- `relational_products` and `relational_store_products` are not persisted on the public website DB.

The production pipeline does not build separate experimental database copies. It produces and publishes only its serving SQLite using the established `compact-web-v2` implementation. No future crawl or publish is blocked by a DB megabyte threshold.

The browser reader (`web/sqlite-catalog.js`) remains backward-compatible with both legacy overlay-v9 and `compact-web-v2` serving files.
