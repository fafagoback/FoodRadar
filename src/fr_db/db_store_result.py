"""Run the pinned FR price and lifecycle logic for one store."""
from compact_direct import CompactCollection, CompactStore
from serving_state import store_identity
from compact_direct import weekly_shop
from price_retention import retention_cutoff, _at
from storage_lifecycle import _expired


def compute_store(store_id, snapshots, *, prior_shop=None, prior_metadata=None, prior_batches=(), retention_at=None):
    """Return the complete store result and per-batch counters for the SQLite writer.

    Each snapshot is (batch ID, decoded document, excluded). A missing document
    is a census miss unless the store was explicitly excluded from the batch.
    """
    part = CompactStore(":memory:", empty=True)
    state = CompactCollection([part])
    try:
        if prior_shop is not None:
            if prior_shop[0]["store_uuid"] != store_id:
                raise ValueError("Previous record belongs to another store")
            part.put_shop(*prior_shop)
            state.lookup[store_id] = part
        state.meta.update(prior_metadata or {})
        state.batches.extend(prior_batches)
        counts = {}
        for batch, document, excluded in snapshots:
            if document is not None and (excluded or store_identity(document)[0] != store_id):
                raise ValueError("Invalid store snapshot for task")
            docs = [] if document is None else [document]
            counts[batch] = state.apply_batch(docs, batch, [store_id] if excluded else [])
            if retention_at is None or batch != snapshots[-1][0]:
                state.refresh_weekly(batch)
        shop = state.shop(store_id) if store_id in state.lookup else None
        retention=None
        if retention_at is not None:
            shop,retention=retain_shop(shop,retention_at)
            last=snapshots[-1][0] if snapshots else state.meta.get("latest_batch")
            if shop and last:
                weekly_shop(*shop,last)
        return {"store_uuid":store_id,"shop":shop,"counts":counts,"retention":retention}
    finally:
        state.close()


def retain_shop(shop, now):
    """Exact per-store equivalent of canonical 60-day price and entity retention."""
    cutoff=retention_cutoff(now)
    lifecycle={"removed_inactive_stores":0,"removed_inactive_products":0}
    report={"cutoff":cutoff,"removed_observations":0,"lifecycle":lifecycle}
    if shop is None:
        return None,report
    store,products,quotes=shop
    boundary=_at(cutoff)
    kept=[q for q in quotes if _at(q[3])>=boundary]
    report["removed_observations"]=len(quotes)-len(kept)
    evidence={q[2] for q in kept}
    if store.get("status")!="active" and _expired(store.get("last_seen"),boundary) and not evidence:
        lifecycle["removed_inactive_stores"]=1
        lifecycle["removed_inactive_products"]=len(products)
        return None,report
    retained=[p for p in products if p.get("status")=="active"
              or not _expired(p.get("last_seen"),boundary)
              or p.get("product_uuid") in evidence]
    lifecycle["removed_inactive_products"]=len(products)-len(retained)
    return (store,retained,kept),report

def write_store(part, result):
    """Copy a verified worker result using the FR storage codec."""
    shop = result["shop"]
    if shop is None:
        return
    if shop[0]["store_uuid"] != result["store_uuid"]:
        raise ValueError("Worker result belongs to another store")
    part.put_shop(*shop)
