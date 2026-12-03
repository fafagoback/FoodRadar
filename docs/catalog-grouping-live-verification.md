# Multi-category request live acceptance (2026-12-03)

FR probe runs [#559](https://github.com/fafagoback/FoodRadar/actions/runs/47010002776) and [#560](https://github.com/fafagoback/FoodRadar/actions/runs/47010329510).

The first run tested 3 stores (22 requests); all reverted to single-category capture without losing products. The second run actually sent multiple section UUIDs, testing 3 stores (25 requests). Each grouped response returned only one requested parent category (including its native child groups), despite reporting hasMore=false. Single-category fallback matched the complete original item inventory for all 3 stores. Zero grouped captures met acceptance. This result does not establish that all stores or future API versions behave identically.

Keep catalog_grouping=false in FR and FRT. Do not treat hasMore=false alone as proof of coverage across multiple requested categories. The opt-in implementation and fail-closed regression test remain available; scripts/probe_catalog_grouping.py is a bounded manual read-only check, not a scheduled workflow. No production Raw, pool or DB was changed by the probe.
