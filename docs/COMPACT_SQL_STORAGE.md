# FoodRadar serving SQLite: one canonical product inventory

The production file in `DB/current.json` persists product rows **once**:
`shop_state` is the canonical per-store full product record and native SKU,
`dictionary` shares product strings, `price_history` holds exact 60-day
observations, and `relational_frontend_index` is a small derived browse
index. The SQL `relational_stores` and `relational_prices` remain physical
for indexed lookups. The complete `relational_products` and
`relational_store_products` tables **are not persisted on the public
website DB** because they duplicated every product already contained in
the canonical compressed inventory. Counts and identities are validated
before dropping those build-time projections.

To obtain a conventional full SQL store→product→price database, run the
opt-in materialization step against verified HF State:

```bash
python scripts/build_relational_overlay_v9.py --checkpoint data/state-checkpoint \
  --output data/adhoc-relational.db --materialize-inventory
```

This is a **generated view file**, not an additional daily HF copy.
The site keeps the original compressed inventory and price history.
Always verify full SQL export and browser site against the same source
counts; do not publish both files permanently.

The published format deliberately keeps the existing
`foodradar-relational-overlay-v9` pointer contract because browser code
already reads the canonical compressed tables and never queries the
duplicate physical product projection.
