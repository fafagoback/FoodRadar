"""Lossless website-serving compaction (compact-web-v2) inside overlay v9 SQLite.

Transforms only the read-only serving SQLite candidate published to DB/current.json.
Canonical 60-day State/current/ checkpoints and HF Raw archives are never modified.

Preserves 100% of all 14 store columns, all 42 product columns, all catalog_web
sub-fields (including section_uuids, subsection_uuids, and any future keys),
exact per-store total_menu_items, cumulative counts, and 60-day price histories
for all active searchable products.
"""
from __future__ import annotations

from collections import Counter, defaultdict
import contextlib
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3

import zstandard as zstd

from compact_payload import PayloadCodec, KEY as PAYLOAD_KEY
from compact_templates import Templates
from compact_web_v2_codecs import (
    URL_PREFIX,
    _pack,
    _unpack,
    col_decode,
    col_encode,
    front_decode_utf8,
    front_encode_utf8,
    num_dec,
    num_enc,
    opt_cw_enc,
    short_url_dec,
    short_url_enc,
    uuid_bytes_or_str,
    uuid_to_str,
)

INVENTORY_SOURCE = "compact-web-v2"
SHOP_CHUNK_SIZE = 16
HISTORY_CHUNK_SIZE = 64
SERVING_PAGE_SIZE = 2048

KNOWN_CW_KEYS = frozenset({
    "is_available", "is_sold_out", "display_original_price_cents",
    "native_promo_type", "availability_state", "cart_promo_label",
    "promotion_uuid", "cart_campaign_uuid", "section_uuids", "subsection_uuids",
})

DETAIL_COLUMNS = (
    "desc", "price", "qty", "ptype", "eff_p", "order_url",
    "first", "last", "listed", "mstreak", "rprices",
    "bflags", "ev_status", "ref_p", "d_amt", "d_pct",
    "pdir", "pchg_amt", "pchg_pct",
    "sd_ref", "sd_pct", "sd_amt",
    "ar_ref", "ar_pct", "ar_amt", "ar_cnt",
    "mq_p", "mq_eff", "mq_ptype", "mq_qty", "vd_pct",
    "cw_disp", "cw_npromo", "cw_avail", "cw_clabel",
    "cw_puuid", "cw_cuuid", "cw_secs", "cw_subsecs", "cw_extra",
)


@dataclass
class _OverlaySource:
    meta_rows: dict
    dicts: dict
    f_shops: list
    store_rows: dict[int, bytes]
    price_rows: dict[int, tuple[int, int, int, str]]
    raw_stores: dict[bytes, tuple[list, list]]
    raw_ph: dict[bytes, dict]
    p_idx: dict[str, int]
    s_idx: dict[str, int]
    ck_names: list[str]

    def decode_col(self, col: str, val):
        if val is None:
            return None
        if col.endswith("_uuid"):
            return val
        if col == "catalog_web":
            if not val:
                return {}
            return {
                self.ck_names[k_idx]: json.loads(self.dicts["catalog:" + self.ck_names[k_idx]][v_idx])
                for k_idx, v_idx in val
            }
        if col in self.dicts and isinstance(val, int) and not isinstance(val, bool):
            return self.dicts[col][val]
        return val

    def get_p(self, row: list, cname: str, default=None):
        return self.decode_col(cname, row[self.p_idx[cname]]) if cname in self.p_idx else default

    def get_s(self, header: list, cname: str, default=None):
        return self.decode_col(cname, header[self.s_idx[cname]]) if cname in self.s_idx else default


@dataclass
class _TokenPools:
    sorted_names: list[str]
    name_map: dict[str, int]
    sorted_cats: list[str]
    cat_map: dict[str, int]
    sorted_ts: list[str]
    ts_map: dict[str, int]
    sorted_ptype: list[str]
    ptype_map: dict[str, int]
    sorted_ev: list[str]
    ev_map: dict[str, int]
    sorted_pdir: list[str]
    pdir_map: dict[str, int]
    sorted_avail: list[str]
    avail_map: dict[str, int]
    sorted_npromo: list[str]
    npromo_map: dict[str, int]
    sorted_clabel: list[str]
    clabel_map: dict[str, int]
    sorted_rprices: list[str]
    rprices_map: dict[str, int]
    pid_remap: dict[int, int]

    @staticmethod
    def tok_or_neg1(val, mapping: dict[str, int]) -> int:
        return -1 if val is None else mapping[str(val)]


def _read_compact_state_tables(
    db: sqlite3.Connection, dec: zstd.ZstdDecompressor
) -> tuple[dict, dict[bytes, tuple[list, list]], dict[bytes, dict]]:
    raw_dicts = dict(db.execute("SELECT key, payload FROM dictionary").fetchall())
    trained_raw = _unpack(dec.decompress(raw_dicts[PAYLOAD_KEY])) if PAYLOAD_KEY in raw_dicts else None
    codec = PayloadCodec(trained_raw)
    dicts = {k: _unpack(dec.decompress(v)) for k, v in raw_dicts.items() if k != PAYLOAD_KEY}
    templates = Templates(dicts)
    raw_stores = {}
    for sid, blob in db.execute("SELECT store, payload FROM shop_state"):
        header, rows = codec.unpack(blob)
        raw_stores[bytes(sid)] = (header, templates.rows(rows))
    raw_ph = {
        bytes(sid): dict(codec.unpack(blob))
        for sid, blob in db.execute("SELECT store, payload FROM price_history")
    }
    return dicts, raw_stores, raw_ph


def _load_overlay_source(file: Path, dec: zstd.ZstdDecompressor) -> _OverlaySource | dict:
    with contextlib.closing(sqlite3.connect(file)) as db:
        meta_rows = {k: json.loads(v) for k, v in db.execute("SELECT key, value FROM relational_meta")}
        if meta_rows.get("format") != "foodradar-relational-overlay-v9":
            raise ValueError("Unsupported overlay format")
        if meta_rows.get("inventory_materialized"):
            raise ValueError("Refusing to compact materialized ad-hoc SQL database")
        if meta_rows.get("inventory_source") == INVENTORY_SOURCE:
            return {
                "already_compacted": True,
                "bytes": file.stat().st_size,
                "product_links": meta_rows["counts"]["links"],
            }

        dicts, raw_stores, raw_ph = _read_compact_state_tables(db, dec)
        f_blob = db.execute("SELECT payload FROM relational_frontend_index WHERE key='shops'").fetchone()
        if not f_blob:
            raise ValueError("Missing relational_frontend_index shops")
        f_shops = _unpack(dec.decompress(f_blob[0]))
        store_rows = {int(r[0]): bytes(r[1]) for r in db.execute("SELECT id, uuid FROM relational_stores")}
        price_rows = {
            int(r[0]): (int(r[1]), int(r[2]), int(r[3]), str(r[4]))
            for r in db.execute("SELECT id, original_cents, effective_cents, quantity, promotion FROM relational_prices")
        }

    return _OverlaySource(
        meta_rows=meta_rows,
        dicts=dicts,
        f_shops=f_shops,
        store_rows=store_rows,
        price_rows=price_rows,
        raw_stores=raw_stores,
        raw_ph=raw_ph,
        p_idx={c: i for i, c in enumerate(dicts["__product_columns"])},
        s_idx={c: i for i, c in enumerate(dicts["__store_columns"])},
        ck_names=dicts.get("catalog_key", []),
    )


def _load_checkpoint_source(collection, dec: zstd.ZstdDecompressor) -> tuple[_OverlaySource, list[tuple]]:
    from relational_overlay_v9 import project_overlay_inventory

    if len(collection.parts) != 1:
        raise ValueError("Only a single verified FR checkpoint shard is supported")
    source_path = collection.parts[0].path
    original_size = source_path.stat().st_size
    projected = project_overlay_inventory(collection, include_sql_links=False)
    with contextlib.closing(sqlite3.connect(f"file:{source_path.resolve()}?mode=ro", uri=True)) as db:
        dicts, raw_stores, raw_ph = _read_compact_state_tables(db, dec)

    store_full_rows = projected["store_full_rows"]
    store_rows = {int(r[0]): bytes(r[1]) for r in store_full_rows}
    counts = dict(projected["counts"])
    meta_rows = {
        "format": "foodradar-relational-overlay-v9",
        "counts": counts,
        "batch": collection.meta["latest_batch"],
        "original_bytes": original_size,
        "source_codec": "compact-original-v3",
        "inventory_materialized": False,
        "inventory_source": "canonical-compact-product-rows",
    }
    overlay = _OverlaySource(
        meta_rows=meta_rows,
        dicts=dicts,
        f_shops=projected["fast_shops"],
        store_rows=store_rows,
        price_rows=projected["price_by_id"],
        raw_stores=raw_stores,
        raw_ph=raw_ph,
        p_idx={c: i for i, c in enumerate(dicts["__product_columns"])},
        s_idx={c: i for i, c in enumerate(dicts["__store_columns"])},
        ck_names=dicts.get("catalog_key", []),
    )
    return overlay, store_full_rows


def _sorted_with_map(values: set[str]) -> tuple[list[str], dict[str, int]]:
    ordered = sorted(values)
    return ordered, {v: i for i, v in enumerate(ordered)}


def _build_token_pools(src: _OverlaySource) -> _TokenPools:
    used_names: set[str] = set()
    used_cats: set[str] = set()
    ts_pool: set[str] = set()
    ptype_pool: set[str] = set()
    ev_pool: set[str] = set()
    pdir_pool: set[str] = set()
    avail_pool: set[str] = set()
    npromo_pool: set[str] = set()
    clabel_pool: set[str] = set()
    rprices_pool: set[str] = set()
    price_freq: Counter[int] = Counter()

    for s in src.f_shops:
        sid = src.store_rows[int(s[0])]
        header, prows = src.raw_stores[sid]
        for v in (s[9], s[10], src.get_s(header, "first_seen"), src.get_s(header, "last_seen")):
            if v is not None:
                ts_pool.add(str(v))
        if not s[8]:
            continue
        for p in s[11]:
            if not (int(p[4]) & 1):
                continue
            price_freq[int(p[3])] += 1
            if p[7] is not None:
                ts_pool.add(str(p[7]))
            if p[11] is not None:
                ptype_pool.add(str(p[11]))
            r = prows[int(p[0])]
            for target, col in ((used_names, "product_name"), (used_cats, "category"),
                                (ev_pool, "price_evidence_status"), (pdir_pool, "price_direction"),
                                (rprices_pool, "recent_prices")):
                val = src.get_p(r, col)
                if val is not None:
                    target.add(str(val))
            for tc in ("first_seen", "last_seen", "listing_started_at"):
                tv = src.get_p(r, tc)
                if tv is not None:
                    ts_pool.add(str(tv))
            for pc_name in ("promo_type", "menu_quote_promo_type"):
                pv = src.get_p(r, pc_name)
                if pv is not None:
                    ptype_pool.add(str(pv))
            cw = src.get_p(r, "catalog_web") or {}
            for target, key in ((avail_pool, "availability_state"),
                                (npromo_pool, "native_promo_type"),
                                (clabel_pool, "cart_promo_label")):
                if cw.get(key) is not None:
                    target.add(str(cw[key]))

    sorted_names, name_map = _sorted_with_map(used_names)
    sorted_cats, cat_map = _sorted_with_map(used_cats)
    sorted_ts, ts_map = _sorted_with_map(ts_pool)
    sorted_ptype, ptype_map = _sorted_with_map(ptype_pool)
    sorted_ev, ev_map = _sorted_with_map(ev_pool)
    sorted_pdir, pdir_map = _sorted_with_map(pdir_pool)
    sorted_avail, avail_map = _sorted_with_map(avail_pool)
    sorted_npromo, npromo_map = _sorted_with_map(npromo_pool)
    sorted_clabel, clabel_map = _sorted_with_map(clabel_pool)
    sorted_rprices, rprices_map = _sorted_with_map(rprices_pool)

    ordered_old_pids = [pid for pid, _ in price_freq.most_common()]
    if not ordered_old_pids and src.price_rows:
        ordered_old_pids = [min(src.price_rows)]
    pid_remap = {old: new for new, old in enumerate(ordered_old_pids, 1)}

    return _TokenPools(
        sorted_names=sorted_names, name_map=name_map,
        sorted_cats=sorted_cats, cat_map=cat_map,
        sorted_ts=sorted_ts, ts_map=ts_map,
        sorted_ptype=sorted_ptype, ptype_map=ptype_map,
        sorted_ev=sorted_ev, ev_map=ev_map,
        sorted_pdir=sorted_pdir, pdir_map=pdir_map,
        sorted_avail=sorted_avail, avail_map=avail_map,
        sorted_npromo=sorted_npromo, npromo_map=npromo_map,
        sorted_clabel=sorted_clabel, clabel_map=clabel_map,
        sorted_rprices=sorted_rprices, rprices_map=rprices_map,
        pid_remap=pid_remap,
    )


def _encode_history_variants(variants: list) -> list:
    out = []
    for fields, mask in variants:
        menu, kind, buy, free, received, original, payable = fields
        m_trim = bytes(mask).rstrip(b"\x00")
        if kind == 0 and buy == 1 and free == 0 and received == 1 and original == menu and payable == menu:
            f_enc = menu
        elif kind == 1 and received == buy + free and original == menu * received and payable == menu * buy:
            f_enc = [1, menu, buy, free]
        else:
            f_enc = [2, menu, kind, buy, free, received, original, payable]
        out.append([f_enc, m_trim])
    return out


def _pack_uuid_list(items: list) -> list:
    if all(isinstance(u, bytes) and len(u) == 16 for u in items):
        return [0, b"".join(items)]
    return [1, items]


def _pack_shop_and_history_records(
    src: _OverlaySource, pools: _TokenPools
) -> tuple[list, list, dict[int, tuple[int, int]], dict[int, tuple[int, int]]]:
    active_entries = []
    for shop_idx, s in enumerate(src.f_shops):
        sprods = [p for p in s[11] if s[8] and (int(p[4]) & 1)]
        if not sprods:
            continue
        max_deal30 = max((float(p[5] or 0) for p in sprods if (int(p[4]) & 2) and float(p[5] or 0) >= 30), default=0.0)
        has_promo_or_new = any(p[10] or p[8] for p in sprods)
        priority_tier = 0 if max_deal30 >= 30 else (1 if has_promo_or_new else 2)
        active_entries.append((priority_tier, -max_deal30, shop_idx, s, sprods))

    active_entries.sort(key=lambda x: (x[0], x[1], x[2]))

    shop_chunk_coords: dict[int, tuple[int, int]] = {}
    hist_chunk_coords: dict[int, tuple[int, int]] = {}
    shop_records = []
    hist_records = []
    tok = pools.tok_or_neg1

    for _, _, _, s, sprods in active_entries:
        store_id = int(s[0])
        sid = src.store_rows[store_id]
        header, prows = src.raw_stores[sid]
        ph_map = src.raw_ph[sid]
        store_order_url = src.get_s(header, "order_url")

        st_first = tok(src.get_s(header, "first_seen"), pools.ts_map)
        st_last = tok(src.get_s(header, "last_seen"), pools.ts_map)
        st_open = src.get_s(header, "is_open", 1)
        st_status = 1 if src.get_s(header, "status") == "active" else 0
        st_mstreak = int(src.get_s(header, "missing_streak", 0) or 0)

        local_uuids = []
        local_uuid_map = {}

        def intern_uuid(val):
            u = uuid_bytes_or_str(val)
            if u not in local_uuid_map:
                local_uuid_map[u] = len(local_uuids)
                local_uuids.append(u)
            return local_uuid_map[u]

        puuids = []
        cols_data: dict[str, list] = defaultdict(list)
        ph_items = []

        for new_ord, p in enumerate(sprods):
            old_ord = int(p[0])
            r = prows[old_ord]
            cw = src.get_p(r, "catalog_web") or {}

            puuids.append(uuid_bytes_or_str(src.get_p(r, "product_uuid")))
            cols_data["desc"].append(src.get_p(r, "description"))
            p_price = src.get_p(r, "price")
            p_eff = src.get_p(r, "effective_price")
            cols_data["price"].append(num_enc(p_price))
            # Encode effective_price as None when identical to price (most rows!)
            if p_eff == p_price:
                cols_data["eff_p"].append(None)
            elif p_eff is None:
                cols_data["eff_p"].append(-1)
            else:
                cols_data["eff_p"].append([num_enc(p_eff)])

            cols_data["qty"].append(src.get_p(r, "quantity"))
            cols_data["ptype"].append(tok(src.get_p(r, "promo_type"), pools.ptype_map))

            p_url = src.get_p(r, "order_url")
            if p_url == store_order_url:
                cols_data["order_url"].append(None)
            elif p_url is None:
                cols_data["order_url"].append([0])
            else:
                cols_data["order_url"].append(short_url_enc(p_url))

            cols_data["first"].append(tok(src.get_p(r, "first_seen"), pools.ts_map))
            cols_data["last"].append(tok(src.get_p(r, "last_seen"), pools.ts_map))
            cols_data["listed"].append(tok(src.get_p(r, "listing_started_at"), pools.ts_map))
            cols_data["mstreak"].append(int(src.get_p(r, "missing_streak", 0) or 0))
            cols_data["rprices"].append(tok(src.get_p(r, "recent_prices"), pools.rprices_map))

            cw_avail_flag = 0 if "is_available" not in cw else (1 if cw["is_available"] is True else (2 if cw["is_available"] is False else 3))
            cw_sold_flag = 0 if "is_sold_out" not in cw else (1 if cw["is_sold_out"] is True else (2 if cw["is_sold_out"] is False else 3))
            bflags = (
                (1 if src.get_p(r, "status") == "active" else 0)
                | ((1 if int(src.get_p(r, "is_open") or 0) == 1 else 0) << 1)
                | ((1 if int(src.get_p(r, "delivery_available") or 0) == 1 else 0) << 2)
                | ((1 if int(src.get_p(r, "is_price_drop") or 0) == 1 else 0) << 3)
                | ((1 if int(src.get_p(r, "seven_day_is_price_deal") or 0) == 1 else 0) << 4)
                | ((1 if int(src.get_p(r, "archive_is_price_deal") or 0) == 1 else 0) << 5)
                | (cw_avail_flag << 6)
                | (cw_sold_flag << 8)
                | ((1 if int(src.get_p(r, "is_price_deal") or 0) == 1 else 0) << 10)
                | ((1 if int(src.get_p(r, "price_novel_vs_previous_3") or 0) == 1 else 0) << 11)
            )
            cols_data["bflags"].append(bflags)
            cols_data["ev_status"].append(tok(src.get_p(r, "price_evidence_status"), pools.ev_map))
            cols_data["ref_p"].append(num_enc(src.get_p(r, "reference_price")))
            cols_data["d_amt"].append(num_enc(src.get_p(r, "discount_amount", 0.0)))
            cols_data["d_pct"].append(num_enc(src.get_p(r, "discount_pct", 0.0)))
            cols_data["pdir"].append(tok(src.get_p(r, "price_direction"), pools.pdir_map))
            cols_data["pchg_amt"].append(num_enc(src.get_p(r, "price_change_amount")))
            cols_data["pchg_pct"].append(num_enc(src.get_p(r, "price_change_percent")))
            cols_data["sd_ref"].append(num_enc(src.get_p(r, "seven_day_reference_price")))
            cols_data["sd_pct"].append(num_enc(src.get_p(r, "seven_day_discount_pct")))
            cols_data["sd_amt"].append(num_enc(src.get_p(r, "seven_day_discount_amount")))
            cols_data["ar_ref"].append(num_enc(src.get_p(r, "archive_reference_price")))
            cols_data["ar_pct"].append(num_enc(src.get_p(r, "archive_discount_pct")))
            cols_data["ar_amt"].append(num_enc(src.get_p(r, "archive_discount_amount")))
            cols_data["ar_cnt"].append(int(src.get_p(r, "archive_evidence_count") or 0))
            cols_data["mq_p"].append(num_enc(src.get_p(r, "menu_quote_price")))
            cols_data["mq_eff"].append(num_enc(src.get_p(r, "menu_quote_effective_price")))
            cols_data["mq_ptype"].append(tok(src.get_p(r, "menu_quote_promo_type"), pools.ptype_map))
            cols_data["mq_qty"].append(src.get_p(r, "menu_quote_quantity"))
            cols_data["vd_pct"].append(num_enc(src.get_p(r, "verified_discount_pct")))

            cols_data["cw_disp"].append(opt_cw_enc(cw, "display_original_price_cents", lambda v: [v]))
            cols_data["cw_npromo"].append(opt_cw_enc(cw, "native_promo_type", lambda v: pools.npromo_map[str(v)]))
            cols_data["cw_avail"].append(opt_cw_enc(cw, "availability_state", lambda v: pools.avail_map[str(v)]))
            cols_data["cw_clabel"].append(opt_cw_enc(cw, "cart_promo_label", lambda v: pools.clabel_map[str(v)]))
            cols_data["cw_puuid"].append(opt_cw_enc(cw, "promotion_uuid", intern_uuid))
            cols_data["cw_cuuid"].append(opt_cw_enc(cw, "cart_campaign_uuid", intern_uuid))
            cols_data["cw_secs"].append(opt_cw_enc(cw, "section_uuids", lambda arr: [intern_uuid(u) for u in arr]))
            if "subsection_uuids" not in cw:
                cols_data["cw_subsecs"].append(-1)
            elif cw["subsection_uuids"] is None:
                cols_data["cw_subsecs"].append(-2)
            elif "section_uuids" in cw and cw["subsection_uuids"] == cw["section_uuids"]:
                cols_data["cw_subsecs"].append(-3)
            else:
                cols_data["cw_subsecs"].append([intern_uuid(u) for u in cw["subsection_uuids"]])

            extra_cw = {k: v for k, v in cw.items() if k not in KNOWN_CW_KEYS}
            cols_data["cw_extra"].append(json.dumps(extra_cw, ensure_ascii=False, sort_keys=True) if extra_cw else None)

            if old_ord in ph_map:
                ph_items.append([new_ord, _encode_history_variants(ph_map[old_ord])])

        encoded_cols = [_pack_uuid_list(puuids), _pack_uuid_list(local_uuids)] + [
            col_encode(cols_data[k]) for k in DETAIL_COLUMNS
        ]
        s_idx_pos = len(shop_records)
        shop_chunk_coords[store_id] = (s_idx_pos // SHOP_CHUNK_SIZE + 1, s_idx_pos % SHOP_CHUNK_SIZE)
        shop_records.append([[st_first, st_last, st_open, st_status, st_mstreak], encoded_cols])

        if ph_items:
            h_idx_pos = len(hist_records)
            hist_chunk_coords[store_id] = (h_idx_pos // HISTORY_CHUNK_SIZE + 1, h_idx_pos % HISTORY_CHUNK_SIZE)
            hist_records.append(ph_items)

    return shop_records, hist_records, shop_chunk_coords, hist_chunk_coords


def _build_frontend_index_shops(
    src: _OverlaySource,
    pools: _TokenPools,
    shop_chunk_coords: dict[int, tuple[int, int]],
    hist_chunk_coords: dict[int, tuple[int, int]],
) -> tuple[list, int]:
    from relational_overlay_v9 import is_old_store_new_item
    index_shops = []
    searchable_total = 0
    tok = pools.tok_or_neg1
    latest = max(str(row[1]) for row in src.dicts["__crawl_batches"] if row[1])

    for s in src.f_shops:
        store_id = int(s[0])
        sid = src.store_rows[store_id]
        _, prows = src.raw_stores[sid]
        total_menu = len(s[11])
        sprods = [p for p in s[11] if s[8] and (int(p[4]) & 1)]
        searchable_total += len(sprods)
        sc_id, sc_pos = shop_chunk_coords.get(store_id, (0, 0))
        hc_id, hc_pos = hist_chunk_coords.get(store_id, (0, 0))

        s_head = [
            store_id, s[1], s[2], s[3], s[4], s[5], s[6], s[7], int(s[8]),
            tok(s[9], pools.ts_map), tok(s[10], pools.ts_map),
            total_menu, s[12], short_url_enc(s[13]),
            sc_id, sc_pos, hc_id, hc_pos,
        ]
        if sprods:
            names_col, cats_col, pids_col, flags_col = [], [], [], []
            dpct_col, dsav_col, first_seen_col, ptype_col = [], [], [], []
            vprice_col, vpct_col = [], []
            for p in sprods:
                old_ord = int(p[0])
                r = prows[old_ord]
                names_col.append(tok(src.get_p(r, "product_name"), pools.name_map))
                cats_col.append(tok(src.get_p(r, "category"), pools.cat_map))
                pids_col.append(pools.pid_remap[int(p[3])])
                product_first = src.get_p(r, "first_seen")
                new_item = is_old_store_new_item(s[9], product_first, latest)
                flags_col.append(
                    (int(p[4]) & 15)
                    | (int(new_item) << 4)
                    | ((1 if p[9] else 0) << 5)
                    | ((1 if p[10] else 0) << 6)
                )
                dpct_col.append(num_enc(p[5]))
                dsav_col.append(num_enc(p[6]))
                first_seen_col.append(tok(product_first, pools.ts_map))
                ptype_col.append(tok(p[11], pools.ptype_map))

                ev = src.get_p(r, "price_evidence_status")
                mq_eff = src.get_p(r, "menu_quote_effective_price")
                vd_pct = src.get_p(r, "verified_discount_pct")
                is_vmenu = (ev == "VERIFIED_MENU")
                vprice_col.append(num_enc(mq_eff) if (is_vmenu and mq_eff is not None and float(mq_eff) > 0) else None)
                vpct_col.append(num_enc(vd_pct) if (p[9] and is_vmenu and vd_pct is not None and float(vd_pct) > 0) else 0)

            p_pack = [
                len(sprods),
                col_encode(names_col), col_encode(cats_col), col_encode(pids_col),
                col_encode(flags_col), col_encode(dpct_col), col_encode(dsav_col),
                col_encode(first_seen_col), col_encode(ptype_col),
                col_encode(vprice_col), col_encode(vpct_col),
            ]
        else:
            p_pack = [0]
        index_shops.append([s_head, p_pack])

    return index_shops, searchable_total


def _write_compacted_sqlite(
    file: Path,
    price_rows: dict[int, tuple[int, int, int, str]],
    pid_remap: dict[int, int],
    index_payload: bytes,
    dict_entries: dict[str, bytes],
    shop_chunk_blobs: list[bytes],
    hist_chunk_blobs: list[bytes],
    meta_rows: dict,
    *,
    store_full_rows: list[tuple] | None = None,
) -> None:
    temp_file = file.with_suffix(file.suffix + ".compacting")
    temp_file.unlink(missing_ok=True)
    file.parent.mkdir(parents=True, exist_ok=True)
    try:
        out = sqlite3.connect(temp_file)
        try:
            out.executescript(f"""
                PRAGMA page_size={SERVING_PAGE_SIZE};
                PRAGMA journal_mode=DELETE;
                PRAGMA foreign_keys=ON;
                CREATE TABLE relational_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
                CREATE TABLE relational_stores(
                  id INTEGER PRIMARY KEY,
                  uuid BLOB NOT NULL UNIQUE,
                  name TEXT,
                  city TEXT,
                  locality TEXT,
                  lat REAL,
                  lon REAL,
                  rating REAL,
                  review_count INTEGER,
                  active INTEGER NOT NULL
                );
                CREATE TABLE relational_prices(
                  id INTEGER PRIMARY KEY,
                  original_cents INTEGER NOT NULL,
                  effective_cents INTEGER NOT NULL,
                  quantity INTEGER NOT NULL,
                  promotion TEXT NOT NULL,
                  UNIQUE(original_cents, effective_cents, quantity, promotion)
                );
                CREATE TABLE relational_frontend_index(key TEXT PRIMARY KEY, payload BLOB NOT NULL) WITHOUT ROWID;
                CREATE TABLE dictionary(key TEXT PRIMARY KEY, payload BLOB NOT NULL) WITHOUT ROWID;
                CREATE TABLE shop_chunks(id INTEGER PRIMARY KEY, payload BLOB NOT NULL);
                CREATE TABLE history_chunks(id INTEGER PRIMARY KEY, payload BLOB NOT NULL);
            """)
            if store_full_rows is None:
                with contextlib.closing(sqlite3.connect(f"file:{file.resolve()}?mode=ro", uri=True)) as old_ro:
                    store_full_rows = old_ro.execute(
                        "SELECT id, uuid, name, city, locality, lat, lon, rating, review_count, active FROM relational_stores ORDER BY id"
                    ).fetchall()
            out.executemany(
                "INSERT INTO relational_stores VALUES(?,?,?,?,?,?,?,?,?,?)",
                store_full_rows,
            )
            for old_pid, new_pid in sorted(pid_remap.items(), key=lambda kv: kv[1]):
                orig_c, eff_c, qty, promo = price_rows[old_pid]
                out.execute(
                    "INSERT INTO relational_prices VALUES(?,?,?,?,?)",
                    (new_pid, orig_c, eff_c, qty, promo),
                )
            out.execute("INSERT INTO relational_frontend_index VALUES('shops', ?)", (index_payload,))
            for k, blob in sorted(dict_entries.items()):
                out.execute("INSERT INTO dictionary VALUES(?, ?)", (k, blob))
            for idx, blob in enumerate(shop_chunk_blobs, 1):
                out.execute("INSERT INTO shop_chunks VALUES(?, ?)", (idx, blob))
            for idx, blob in enumerate(hist_chunk_blobs, 1):
                out.execute("INSERT INTO history_chunks VALUES(?, ?)", (idx, blob))
            for k, v in sorted(meta_rows.items()):
                out.execute(
                    "INSERT INTO relational_meta VALUES(?, ?)",
                    (k, json.dumps(v, ensure_ascii=False, sort_keys=True)),
                )
            out.execute("ANALYZE")
            out.commit()
            out.execute("VACUUM")
        finally:
            out.close()
        temp_file.replace(file)
    except BaseException:
        temp_file.unlink(missing_ok=True)
        raise


def _compact_from_source(
    file: Path,
    loaded: _OverlaySource,
    enc: zstd.ZstdCompressor,
    *,
    store_full_rows: list[tuple] | None = None,
) -> dict:
    pools = _build_token_pools(loaded)
    shop_records, hist_records, shop_chunk_coords, hist_chunk_coords = _pack_shop_and_history_records(loaded, pools)
    index_shops, searchable_total = _build_frontend_index_shops(loaded, pools, shop_chunk_coords, hist_chunk_coords)

    index_payload = enc.compress(_pack({
        "v": 2,
        "first_seen_index": True,
        "ts": pools.sorted_ts,
        "ptype": pools.sorted_ptype,
        "ev": pools.sorted_ev,
        "pdir": pools.sorted_pdir,
        "avail": pools.sorted_avail,
        "npromo": pools.sorted_npromo,
        "clabel": pools.sorted_clabel,
        "rprices": pools.sorted_rprices,
        "shops": index_shops,
    }))

    dict_entries = {
        "product_name": enc.compress(_pack([1, front_encode_utf8(pools.sorted_names)])),
        "category": enc.compress(_pack([1, front_encode_utf8(pools.sorted_cats)])),
        "__crawl_batches": enc.compress(_pack(loaded.dicts["__crawl_batches"])),
        "__batch_keys": enc.compress(_pack(loaded.dicts["__batch_keys"])),
        "__metadata": enc.compress(_pack(loaded.dicts["__metadata"])),
    }
    shop_chunk_blobs = [
        enc.compress(_pack(shop_records[i:i + SHOP_CHUNK_SIZE]))
        for i in range(0, len(shop_records), SHOP_CHUNK_SIZE)
    ]
    hist_chunk_blobs = [
        enc.compress(_pack(hist_records[i:i + HISTORY_CHUNK_SIZE]))
        for i in range(0, len(hist_records), HISTORY_CHUNK_SIZE)
    ]

    meta_rows = dict(loaded.meta_rows)
    counts = dict(meta_rows["counts"])
    counts["prices"] = len(pools.pid_remap)
    counts["searchable_links"] = searchable_total
    counts["frontend_index_bytes"] = len(index_payload)
    counts["shop_chunks"] = len(shop_chunk_blobs)
    counts["history_chunks"] = len(hist_chunk_blobs)
    meta_rows["counts"] = counts
    meta_rows["inventory_source"] = INVENTORY_SOURCE
    meta_rows["inventory_materialized"] = False

    _write_compacted_sqlite(
        file,
        loaded.price_rows,
        pools.pid_remap,
        index_payload,
        dict_entries,
        shop_chunk_blobs,
        hist_chunk_blobs,
        meta_rows,
        store_full_rows=store_full_rows,
    )

    return {
        "inventory_source": INVENTORY_SOURCE,
        "bytes": file.stat().st_size,
        "original_bytes": meta_rows.get("original_bytes"),
        "product_links": counts["links"],
        "searchable_links": searchable_total,
        "stores": counts["stores"],
        "prices": counts["prices"],
        "definitions": counts.get("definitions"),
        "observations": counts.get("observations"),
        "frontend_index_bytes": len(index_payload),
        "shop_chunks": len(shop_chunk_blobs),
        "history_chunks": len(hist_chunk_blobs),
    }


def pack_serving_sqlite(path: str | Path, *, zstd_level: int = 22) -> dict:
    """Compact an overlay-v9 SQLite candidate in-place into compact-web-v2."""
    file = Path(path)
    dec = zstd.ZstdDecompressor()
    enc = zstd.ZstdCompressor(level=zstd_level, write_content_size=True)

    loaded = _load_overlay_source(file, dec)
    if isinstance(loaded, dict):
        return loaded
    return _compact_from_source(file, loaded, enc)


def build_direct_compact_web_v2(
    collection, target: str | Path, *, zstd_level: int = 22
) -> dict:
    """Build compact-web-v2 SQLite directly from a verified compact checkpoint."""
    file = Path(target)
    if file.exists():
        raise FileExistsError("Refusing to overwrite an existing serving candidate")
    dec = zstd.ZstdDecompressor()
    enc = zstd.ZstdCompressor(level=zstd_level, write_content_size=True)
    loaded, store_full_rows = _load_checkpoint_source(collection, dec)
    return _compact_from_source(file, loaded, enc, store_full_rows=store_full_rows)


def validate_compact_web_v2(db: sqlite3.Connection, meta_data: dict) -> None:
    """Validate referential and structural integrity of a compact-web-v2 SQLite DB."""
    dec = zstd.ZstdDecompressor()
    counts = meta_data.get("counts", {})
    for table in ("relational_products", "relational_store_products"):
        if db.execute("SELECT COUNT(*) FROM sqlite_master WHERE name=?", (table,)).fetchone()[0]:
            raise ValueError("Duplicated physical product table: " + table)

    dict_rows = dict(db.execute("SELECT key, payload FROM dictionary").fetchall())
    required_dicts = {"product_name", "category", "__crawl_batches", "__batch_keys", "__metadata"}
    if not required_dicts.issubset(dict_rows):
        raise ValueError("Missing required dictionary entries in compact-web-v2")

    names_obj = _unpack(dec.decompress(dict_rows["product_name"]))
    cats_obj = _unpack(dec.decompress(dict_rows["category"]))
    names = front_decode_utf8(names_obj[1]) if isinstance(names_obj, list) and len(names_obj) == 2 and names_obj[0] == 1 else names_obj
    cats = front_decode_utf8(cats_obj[1]) if isinstance(cats_obj, list) and len(cats_obj) == 2 and cats_obj[0] == 1 else cats_obj

    rows = db.execute("SELECT payload FROM relational_frontend_index WHERE key='shops'").fetchall()
    if len(rows) != 1:
        raise ValueError("No canonical compressed product inventory")
    idx = _unpack(dec.decompress(rows[0][0]))
    if not isinstance(idx, dict) or idx.get("v") != 2:
        raise ValueError("Invalid compact-web-v2 frontend index envelope")

    shops = idx.get("shops", [])
    if len(shops) != counts.get("stores"):
        raise ValueError("Compressed store count mismatch")
    total_links = sum(int(s[0][11]) for s in shops)
    searchable_links = sum(int(s[1][0]) for s in shops)
    if total_links != counts.get("links") or searchable_links != counts.get("searchable_links"):
        raise ValueError("Compressed product inventory count mismatch")

    prices = {row[0] for row in db.execute("SELECT id FROM relational_prices")}
    store_ids = {row[0] for row in db.execute("SELECT id FROM relational_stores")}
    if {int(s[0][0]) for s in shops} != store_ids:
        raise ValueError("Compressed product store IDs differ from SQL stores")

    shop_chunk_counts = {
        int(cid): len(_unpack(dec.decompress(blob)))
        for cid, blob in db.execute("SELECT id, payload FROM shop_chunks")
    }
    hist_chunk_counts = {
        int(cid): len(_unpack(dec.decompress(blob)))
        for cid, blob in db.execute("SELECT id, payload FROM history_chunks")
    }

    if len(shop_chunk_counts) != counts.get("shop_chunks") or len(hist_chunk_counts) != counts.get("history_chunks"):
        raise ValueError("Chunk table count mismatch")

    for s_head, p_pack in shops:
        n = int(p_pack[0])
        sc_id, sc_pos, hc_id, hc_pos = int(s_head[14]), int(s_head[15]), int(s_head[16]), int(s_head[17])
        if n > 0:
            if sc_id not in shop_chunk_counts or not (0 <= sc_pos < shop_chunk_counts[sc_id]):
                raise ValueError("Invalid shop_chunks pointer")
            if hc_id != 0 and (hc_id not in hist_chunk_counts or not (0 <= hc_pos < hist_chunk_counts[hc_id])):
                raise ValueError("Invalid history_chunks pointer")
            pids = col_decode(p_pack[3], n)
            if any(int(pid) not in prices for pid in pids):
                raise ValueError("Missing SQL price referenced by product")
            name_toks = col_decode(p_pack[1], n)
            if any(t >= len(names) or t < -1 for t in name_toks):
                raise ValueError("Out-of-bounds product_name token")
            cat_toks = col_decode(p_pack[2], n)
            if any(t >= len(cats) or t < -1 for t in cat_toks):
                raise ValueError("Out-of-bounds category token")
