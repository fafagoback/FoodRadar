"""Read the verified FRT checkpoint for the single serving SQLite.

The pinned FR v3 serving encoder remains the only encoder. This adapter
does not change canonical State, create another DB, or re-evaluate prices.
"""
from functools import lru_cache
from types import SimpleNamespace
import json

from compact_checkpoint import text_uuid
from compact_web_v2 import _OverlaySource
from relational_overlay_v9 import project_overlay_inventory


class DecodedSource(_OverlaySource):
    def decode_col(self, col, val):
        if col == "catalog_web":
            return json.loads(val or "{}") if isinstance(val, str) else val or {}
        return val


class ShopRows:
    def __init__(self, collection, sc, pc):
        self.collection, self.sc, self.pc = collection, sc, pc

    @lru_cache(maxsize=2)
    def __getitem__(self, sid):
        store, products = self.collection.lookup[text_uuid(sid)]._state(text_uuid(sid))
        return [store[c] for c in self.sc], [[p[c] for c in self.pc] for p in products]


class HistoryRows:
    def __init__(self, collection, keys):
        self.collection = collection
        idx = {key: i for i, key in enumerate(keys)}
        self.remap = {id(part): [idx[key] for key in part.batches] for part in collection.parts}

    def __getitem__(self, sid):
        sid = text_uuid(sid)
        part = self.collection.lookup[sid]
        indices = self.remap[id(part)]
        def remap(mask):
            bits = int.from_bytes(mask, "little")
            result = 0
            while bits:
                bit = bits & -bits
                n = bit.bit_length() - 1
                if n >= len(indices):
                    raise ValueError("Unknown historical batch index")
                result |= 1 << indices[n]
                bits ^= bit
            return result.to_bytes((result.bit_length() + 7) // 8, "little")
        return {ordinal: [[fields, remap(mask)] for fields, mask in variants]
                for ordinal, variants in part.payload_codec.unpack(part._payload(sid, "price_history"))}


def load_serving_source(collection):
    first = collection.parts[0]
    sc, pc = first.sc, first.pc
    if any(p.sc != sc or p.pc != pc for p in collection.parts):
        raise ValueError("Inconsistent checkpoint schema")
    # The projection uses dictionaries only for global product identity
    # counts and never writes to the supplied collection.
    tokens = {field: sorted({v for part in collection.parts for v in part.d.get(field, [])})
              for field in ("product_name", "category", "description")}
    logical = SimpleNamespace(parts=[SimpleNamespace(d=tokens)], meta=collection.meta,
                              shops=collection.shops, stats=collection.stats,
                              batch_rows=collection.batch_rows)
    projection = project_overlay_inventory(logical, include_sql_links=False)
    keys = sorted({key for part in collection.parts for key in part.batches}, key=lambda k: (k[1], k[0]))
    rows = projection["store_full_rows"]
    return DecodedSource(
        meta_rows={"format": "foodradar-relational-overlay-v9", "counts": dict(projection["counts"]),
                   "batch": collection.meta["latest_batch"],
                   "original_bytes": sum(p.path.stat().st_size for p in collection.parts),
                   "source_codec": "compact-original-v3", "inventory_materialized": False,
                   "inventory_source": "canonical-compact-product-rows"},
        dicts={"__crawl_batches": [list(r) for r in collection.batch_rows()],
               "__batch_keys": [list(k) for k in keys],
               "__metadata": [list(r) for r in sorted(collection.meta.items())]},
        f_shops=projection["fast_shops"], store_rows={int(r[0]): bytes(r[1]) for r in rows},
        price_rows=projection["price_by_id"], raw_stores=ShopRows(collection, sc, pc),
        raw_ph=HistoryRows(collection, keys), p_idx={c: i for i, c in enumerate(pc)},
        s_idx={c: i for i, c in enumerate(sc)}, ck_names=[],
    ), rows
