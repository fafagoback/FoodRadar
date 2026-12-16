"""Lossless website-serving compaction (compact-web-v2) inside overlay v9 SQLite.

Transforms only the read-only serving SQLite candidate published to DB/current.json.
Canonical 60-day State/current/ checkpoints and HF Raw archives are never modified.

Preserves 100% of all 14 store columns, all 42 product columns, all catalog_web
sub-fields (including section_uuids, subsection_uuids, and any future keys),
exact per-store total_menu_items, cumulative counts, and 60-day price histories
for all active searchable products.
"""
from __future__ import annotations

import base64
from collections import Counter, defaultdict
import contextlib
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
import urllib.parse

import zstandard as zstd

from compact_payload import PayloadCodec, KEY as PAYLOAD_KEY
from compact_templates import Templates
from compact_web_v2_codecs import (
    URL_PREFIX,
    _pack,
    _unpack,
    adaptive_cjk_build_table,
    adaptive_cjk_decode,
    adaptive_cjk_encode,
    col_decode,
    col_encode,
    compact_num_dec,
    compact_num_enc,
    front_decode_bytes,
    front_decode_utf8,
    front_encode_bytes,
    front_encode_utf8,
    leb128_decode,
    leb128_encode,
    num_dec,
    num_enc,
    opt_cw_enc,
    pack_uuids_122,
    short_url_dec,
    short_url_enc,
    unpack_uuids_122,
    uuid_bytes_or_str,
    zigzag_leb128_decode,
    zigzag_leb128_encode,
)

INVENTORY_SOURCE = "compact-web-v2"
FIRST_SHOP_CHUNK_SIZE = 16
SHOP_CHUNK_SIZE = 96
UUID_CHUNK_SIZE = 2048
HISTORY_CHUNK_SIZE = 256
SERVING_PAGE_SIZE = 2048

URL_SAFE_CHARS = "-._~!'()*"

KNOWN_CW_KEYS = frozenset({
    "is_available", "is_sold_out", "display_original_price_cents",
    "native_promo_type", "availability_state", "cart_promo_label",
    "promotion_uuid", "cart_campaign_uuid", "section_uuids", "subsection_uuids",
})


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


def _encode_store_url(url, store_name: str | None, store_uuid: bytes):
    if url and isinstance(url, str) and url.startswith(URL_PREFIX):
        rest = url[len(URL_PREFIX):]
        if "/" in rest:
            slug, b64 = rest.rsplit("/", 1)
            try:
                pad = "=" * (-len(b64) % 4)
                raw_b = base64.urlsafe_b64decode(b64 + pad)
                if raw_b == store_uuid and base64.urlsafe_b64encode(raw_b).decode("ascii").rstrip("=") == b64:
                    unq = urllib.parse.unquote(slug)
                    if urllib.parse.quote(unq, safe=URL_SAFE_CHARS) == slug:
                        return None if unq == (store_name or "") else unq
            except Exception:
                pass
    return [short_url_enc(url)]


def _predict_vd_pct(ev_str, disp_c, mq_eff_val, p_val, eff_val):
    if ev_str != "VERIFIED_MENU":
        return 0.0
    if disp_c is not None and disp_c > 0 and mq_eff_val is not None and mq_eff_val > 0:
        dc = disp_c / 100.0
        return ((dc - mq_eff_val) * 100.0) / dc
    if p_val is not None and p_val > 0 and eff_val is not None and eff_val > 0 and eff_val < p_val:
        return ((p_val - eff_val) * 100.0) / p_val
    return 0.0


def _pack_v3_records(src: _OverlaySource, pools: _TokenPools, *, store_sort_key=None, static_columns=None):
    # Static geo cells do not consume product UUID or catalog lineage tables.
    static = static_columns is not None
    encode_column = static_columns if static else col_encode
    tok = pools.tok_or_neg1
    active_entries = []
    for shop_idx, s in enumerate(src.f_shops):
        sprods = [p for p in s[11] if s[8] and (int(p[4]) & 1)]
        if not sprods:
            continue
        store_id = int(s[0])
        sid = src.store_rows[store_id]
        _, prows = src.raw_stores[sid]
        # Sort products within each shop by (category_token, name_token, original_index) for delta compression
        ordered_sprods = sorted(
            sprods,
            key=lambda p: (
                tok(src.get_p(prows[int(p[0])], "category"), pools.cat_map),
                tok(src.get_p(prows[int(p[0])], "product_name"), pools.name_map),
                int(p[0]),
            ),
        )
        max_deal30 = max((float(p[5] or 0) for p in ordered_sprods if (int(p[4]) & 2) and float(p[5] or 0) >= 30), default=0.0)
        has_promo_or_new = any(p[10] or p[8] for p in ordered_sprods)
        priority_tier = 0 if max_deal30 >= 30 else (1 if has_promo_or_new else 2)
        active_entries.append((priority_tier, -max_deal30, shop_idx, s, ordered_sprods))

    if store_sort_key is None:
        active_entries.sort(key=lambda x: (x[0], x[1], x[2]))
    else:
        active_entries.sort(key=lambda x: store_sort_key(x[3]))

    # Partition chunks: Chunk 1 = 16 stores for fast homepage, Chunks 2..N = 96 stores
    chunk_groups = []
    if active_entries:
        chunk_groups.append(active_entries[:FIRST_SHOP_CHUNK_SIZE])
        for i in range(FIRST_SHOP_CHUNK_SIZE, len(active_entries), SHOP_CHUNK_SIZE):
            chunk_groups.append(active_entries[i:i + SHOP_CHUNK_SIZE])

    uuid_chunk_sets: dict[bytes | str, set[int]] = defaultdict(set)
    desc_chunk_sets: dict[str, set[int]] = defaultdict(set)
    all_descs: set[str] = set()
    shop_uuids_cache: dict[int, tuple[list, list]] = {}

    for ch_idx, group in enumerate(() if static else chunk_groups):
        for _, _, _, s, ordered_sprods in group:
            store_id = int(s[0])
            sid = src.store_rows[store_id]
            _, prows = src.raw_stores[sid]
            puuids = []
            luuids = []
            luuid_set = set()
            for p in ordered_sprods:
                r = prows[int(p[0])]
                pu = uuid_bytes_or_str(src.get_p(r, "product_uuid"))
                puuids.append(pu)
                uuid_chunk_sets[pu].add(ch_idx)
                dv = src.get_p(r, "description")
                if dv:
                    all_descs.add(dv)
                    desc_chunk_sets[dv].add(ch_idx)
                cw = src.get_p(r, "catalog_web") or {}
                for k in ("promotion_uuid", "cart_campaign_uuid"):
                    if cw.get(k):
                        lu = uuid_bytes_or_str(cw[k])
                        if lu not in luuid_set:
                            luuid_set.add(lu)
                            luuids.append(lu)
                            uuid_chunk_sets[lu].add(ch_idx)
                for k in ("section_uuids", "subsection_uuids"):
                    arr = cw.get(k)
                    if isinstance(arr, list):
                        for raw_u in arr:
                            lu = uuid_bytes_or_str(raw_u)
                            if lu not in luuid_set:
                                luuid_set.add(lu)
                                luuids.append(lu)
                                uuid_chunk_sets[lu].add(ch_idx)
            shop_uuids_cache[store_id] = (puuids, luuids)

    shared_uuid_list = [
        u for u, chs in sorted(uuid_chunk_sets.items(), key=lambda kv: (min(kv[1]), str(kv[0])))
        if len(chs) >= 2
    ]
    shared_uuid_map = {u: i for i, u in enumerate(shared_uuid_list)}
    shared_desc_list = sorted(d for d, chs in desc_chunk_sets.items() if len(chs) >= 2)
    shared_desc_map = {d: i for i, d in enumerate(shared_desc_list)}

    c1_chars, c2_chars = adaptive_cjk_build_table(
        pools.sorted_names + pools.sorted_cats + sorted(all_descs)
    )

    shop_chunk_coords: dict[int, tuple[int, int]] = {}
    hist_chunk_coords: dict[int, tuple[int, int]] = {}
    shop_chunks_raw = []
    hist_records = []

    for ch_idx, group in enumerate(chunk_groups, 1):
        in_chunk_puuid_cnt: Counter = Counter()
        chunk_rep_uuids = []
        chunk_rep_map = {}
        chunk_descs_set = set()

        for _, _, _, s, ordered_sprods in group:
            store_id = int(s[0])
            sid = src.store_rows[store_id]
            _, prows = src.raw_stores[sid]
            puuids, luuids = ((), ()) if static else shop_uuids_cache[store_id]
            for u in puuids:
                if u not in shared_uuid_map:
                    in_chunk_puuid_cnt[u] += 1
            for u in luuids:
                if u not in shared_uuid_map and u not in chunk_rep_map:
                    # Non-shared local UUIDs live in chunk_rep_uuids for clean sequential puuids
                    chunk_rep_map[u] = len(chunk_rep_uuids)
                    chunk_rep_uuids.append(u)
            for p in ordered_sprods:
                dv = src.get_p(prows[int(p[0])], "description")
                if dv and dv not in shared_desc_map:
                    chunk_descs_set.add(dv)

        for u, cnt in in_chunk_puuid_cnt.most_common():
            if cnt >= 2 and u not in chunk_rep_map:
                chunk_rep_map[u] = len(chunk_rep_uuids)
                chunk_rep_uuids.append(u)

        n_rep = len(chunk_rep_uuids)
        chunk_seq_uuids = []
        chunk_descs = sorted(chunk_descs_set)
        chunk_desc_map = {d: i for i, d in enumerate(chunk_descs)}
        chunk_recs = []

        for pos_in_chunk, (_, _, _, s, ordered_sprods) in enumerate(group):
            store_id = int(s[0])
            shop_chunk_coords[store_id] = (ch_idx, pos_in_chunk)
            sid = src.store_rows[store_id]
            header, prows = src.raw_stores[sid]
            ph_map = src.raw_ph[sid]
            store_order_url = src.get_s(header, "order_url")

            st_first = tok(src.get_s(header, "first_seen"), pools.ts_map)
            st_last = tok(src.get_s(header, "last_seen"), pools.ts_map)
            st_open = src.get_s(header, "is_open", 1)
            st_status = 1 if src.get_s(header, "status") == "active" else 0
            st_mstreak = int(src.get_s(header, "missing_streak", 0) or 0)

            puuids, luuids = ((), ()) if static else shop_uuids_cache[store_id]
            luuid_local_idx = {u: i for i, u in enumerate(luuids)}
            local_map = [
                (n_rep + shared_uuid_map[u]) if u in shared_uuid_map else chunk_rep_map[u]
                for u in luuids
            ]

            def intern_lu(val):
                return luuid_local_idx[uuid_bytes_or_str(val)]

            n = len(ordered_sprods)
            puuid_is_seq = bytearray((n + 7) // 8)
            puuid_nonseq_refs = []

            cols_data: dict[str, list] = defaultdict(list)
            sec_combos = []
            sec_combo_map = {}
            ph_items = []

            for new_ord, p in enumerate(ordered_sprods):
                old_ord = int(p[0])
                r = prows[old_ord]
                cw = src.get_p(r, "catalog_web") or {}
                new_pid = pools.pid_remap[int(p[3])]
                rel_orig, rel_eff, rel_qty, rel_promo = src.price_rows[int(p[3])]

                if not static:
                    u = puuids[new_ord]
                    if u not in shared_uuid_map and u not in chunk_rep_map:
                        puuid_is_seq[new_ord >> 3] |= 1 << (new_ord & 7)
                        chunk_seq_uuids.append(u)
                    elif u in shared_uuid_map:
                        puuid_nonseq_refs.append(n_rep + shared_uuid_map[u])
                    else:
                        puuid_nonseq_refs.append(chunk_rep_map[u])

                dv = src.get_p(r, "description")
                if dv is None:
                    cols_data["desc_refs"].append(-1)
                elif dv == "":
                    cols_data["desc_refs"].append(-2)
                elif dv in shared_desc_map:
                    cols_data["desc_refs"].append(shared_desc_map[dv])
                else:
                    cols_data["desc_refs"].append(-(chunk_desc_map[dv] + 3))

                raw_p = src.get_p(r, "price")
                enc_p = num_enc(raw_p)
                cols_data["price_ex"].append(0 if enc_p == rel_orig else [compact_num_enc(enc_p)])

                raw_mq_p = src.get_p(r, "menu_quote_price")
                enc_mq_p = num_enc(raw_mq_p)
                cols_data["mq_p_ex"].append(0 if enc_mq_p == enc_p else [compact_num_enc(enc_mq_p)])

                ev_raw = src.get_p(r, "price_evidence_status")
                raw_mq_eff = src.get_p(r, "menu_quote_effective_price")
                enc_mq_eff = num_enc(raw_mq_eff)
                has_vprice = (ev_raw == "VERIFIED_MENU" and raw_mq_eff is not None and float(raw_mq_eff) > 0)
                default_mq_eff = rel_eff if has_vprice else None
                cols_data["mq_eff_ex"].append(0 if enc_mq_eff == default_mq_eff else [compact_num_enc(enc_mq_eff)])

                raw_eff = src.get_p(r, "effective_price")
                if raw_eff == raw_p:
                    cols_data["eff_p"].append(0)
                elif raw_eff is None:
                    cols_data["eff_p"].append(-1)
                elif raw_eff == raw_mq_eff:
                    cols_data["eff_p"].append(1)
                else:
                    cols_data["eff_p"].append([compact_num_enc(num_enc(raw_eff))])

                raw_qty = src.get_p(r, "quantity")
                cols_data["qty_ex"].append(0 if raw_qty == rel_qty else [raw_qty])

                raw_mq_qty = src.get_p(r, "menu_quote_quantity")
                default_mq_qty = rel_qty if has_vprice else None
                cols_data["mq_qty_ex"].append(0 if raw_mq_qty == default_mq_qty else [raw_mq_qty])

                raw_ptype = src.get_p(r, "promo_type")
                cols_data["ptype_ex"].append(0 if raw_ptype == rel_promo else [tok(raw_ptype, pools.ptype_map)])

                raw_mq_ptype = src.get_p(r, "menu_quote_promo_type")
                cols_data["mq_ptype_ex"].append(0 if raw_mq_ptype == raw_ptype else [tok(raw_mq_ptype, pools.ptype_map)])

                p_url = src.get_p(r, "order_url")
                if p_url == store_order_url:
                    cols_data["order_url"].append(None)
                elif p_url is None:
                    cols_data["order_url"].append([0])
                else:
                    cols_data["order_url"].append(short_url_enc(p_url))

                listed_tok = tok(p[7], pools.ts_map)
                first_tok = tok(src.get_p(r, "first_seen"), pools.ts_map)
                raw_listed_tok = tok(src.get_p(r, "listing_started_at"), pools.ts_map)
                cols_data["first_ex"].append(0 if first_tok == listed_tok else [first_tok])
                cols_data["listed_ex"].append(0 if raw_listed_tok == listed_tok else [raw_listed_tok])
                cols_data["last"].append(tok(src.get_p(r, "last_seen"), pools.ts_map))
                cols_data["mstreak"].append(int(src.get_p(r, "missing_streak", 0) or 0))

                rp_raw = src.get_p(r, "recent_prices")
                if rp_raw is None:
                    cols_data["rprices"].append(-1)
                else:
                    rp_s = str(rp_raw)
                    if rp_s == "[]":
                        cols_data["rprices"].append(1)
                    elif raw_p is not None and rp_s == f"[{float(raw_p)}]":
                        cols_data["rprices"].append(0)
                    else:
                        cols_data["rprices"].append(rp_s)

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
                cols_data["ev_status"].append(tok(ev_raw, pools.ev_map))

                enc_ref = num_enc(src.get_p(r, "reference_price"))
                enc_sd_ref = num_enc(src.get_p(r, "seven_day_reference_price"))
                cols_data["ref_p"].append(-99 if enc_ref == enc_p else compact_num_enc(enc_ref))
                cols_data["sd_ref"].append(-99 if enc_sd_ref == enc_ref else (-98 if enc_sd_ref == enc_p else compact_num_enc(enc_sd_ref)))

                dpct_v = num_enc(p[5])
                dsav_v = num_enc(p[6])
                enc_sd_pct = num_enc(src.get_p(r, "seven_day_discount_pct"))
                enc_sd_amt = num_enc(src.get_p(r, "seven_day_discount_amount"))
                enc_d_pct = num_enc(src.get_p(r, "discount_pct", 0.0))
                enc_d_amt = num_enc(src.get_p(r, "discount_amount", 0.0))

                cols_data["sd_pct_ex"].append(0 if enc_sd_pct == dpct_v else [enc_sd_pct])
                cols_data["sd_amt_ex"].append(0 if enc_sd_amt == dsav_v else [enc_sd_amt])
                cols_data["d_pct_ex"].append(0 if enc_d_pct == enc_sd_pct else [enc_d_pct])
                cols_data["d_amt_ex"].append(0 if enc_d_amt == enc_sd_amt else [enc_d_amt])

                if not static:
                    cols_data["pdir"].append(tok(src.get_p(r, "price_direction"), pools.pdir_map))
                    cols_data["pchg_amt"].append(num_enc(src.get_p(r, "price_change_amount")))
                    cols_data["pchg_pct"].append(num_enc(src.get_p(r, "price_change_percent")))
                    cols_data["ar_ref"].append(num_enc(src.get_p(r, "archive_reference_price")))
                    cols_data["ar_pct"].append(num_enc(src.get_p(r, "archive_discount_pct")))
                    cols_data["ar_amt"].append(num_enc(src.get_p(r, "archive_discount_amount")))
                    cols_data["ar_cnt"].append(int(src.get_p(r, "archive_evidence_count") or 0))

                disp_raw = cw.get("display_original_price_cents") if "display_original_price_cents" in cw else None
                raw_vd = src.get_p(r, "verified_discount_pct")
                pred_vd = _predict_vd_pct(
                    ev_raw,
                    disp_raw,
                    float(raw_mq_eff) if raw_mq_eff is not None else None,
                    float(raw_p) if raw_p is not None else None,
                    float(raw_eff) if raw_eff is not None else None,
                )
                if raw_vd is not None and float(raw_vd) == pred_vd:
                    cols_data["vd_pct_ex"].append(0)
                else:
                    cols_data["vd_pct_ex"].append([num_enc(raw_vd)])

                cols_data["cw_disp"].append(
                    opt_cw_enc(cw, "display_original_price_cents", lambda v: [compact_num_enc(v)])
                )
                cols_data["cw_npromo"].append(opt_cw_enc(cw, "native_promo_type", lambda v: pools.npromo_map[str(v)]))
                cols_data["cw_avail"].append(opt_cw_enc(cw, "availability_state", lambda v: pools.avail_map[str(v)]))
                cols_data["cw_clabel"].append(opt_cw_enc(cw, "cart_promo_label", lambda v: pools.clabel_map[str(v)]))
                if not static:
                    cols_data["cw_puuid"].append(opt_cw_enc(cw, "promotion_uuid", intern_lu))
                    cols_data["cw_cuuid"].append(opt_cw_enc(cw, "cart_campaign_uuid", intern_lu))

                    secs_enc = opt_cw_enc(cw, "section_uuids", lambda arr: [intern_lu(u) for u in arr])
                    if isinstance(secs_enc, list) and len(secs_enc) == 1:
                        secs_enc = secs_enc[0]
                    sec_key = tuple(secs_enc) if isinstance(secs_enc, list) else secs_enc
                    if sec_key not in sec_combo_map:
                        sec_combo_map[sec_key] = len(sec_combos)
                        sec_combos.append(secs_enc)
                    cols_data["cw_secs"].append(sec_combo_map[sec_key])

                    if "subsection_uuids" not in cw:
                        cols_data["cw_subsecs"].append(-1)
                    elif cw["subsection_uuids"] is None:
                        cols_data["cw_subsecs"].append(-2)
                    elif "section_uuids" in cw and cw["subsection_uuids"] == cw["section_uuids"]:
                        cols_data["cw_subsecs"].append(-3)
                    else:
                        cols_data["cw_subsecs"].append([intern_lu(u) for u in cw["subsection_uuids"]])

                    extra_cw = {k: v for k, v in cw.items() if k not in KNOWN_CW_KEYS}
                    cols_data["cw_extra"].append(json.dumps(extra_cw, ensure_ascii=False, sort_keys=True) if extra_cw else None)

                if old_ord in ph_map:
                    ph_items.append((new_ord, ph_map[old_ord], enc_p))

            cols_packed = [
                bytes(puuid_is_seq),
                leb128_encode(puuid_nonseq_refs),
                encode_column(local_map, allow_split_ex=True),
                encode_column(cols_data["desc_refs"], allow_split_ex=True),
                encode_column(cols_data["price_ex"], allow_split_ex=True),
                encode_column(cols_data["mq_p_ex"], allow_split_ex=True),
                encode_column(cols_data["mq_eff_ex"], allow_split_ex=True),
                encode_column(cols_data["eff_p"], allow_split_ex=True),
                encode_column(cols_data["qty_ex"], allow_split_ex=True),
                encode_column(cols_data["mq_qty_ex"], allow_split_ex=True),
                encode_column(cols_data["ptype_ex"], allow_split_ex=True),
                encode_column(cols_data["mq_ptype_ex"], allow_split_ex=True),
                encode_column(cols_data["order_url"], allow_split_ex=True),
                encode_column(cols_data["first_ex"], allow_split_ex=True),
                encode_column(cols_data["listed_ex"], allow_split_ex=True),
                encode_column(cols_data["last"], allow_split_ex=True),
                encode_column(cols_data["mstreak"], allow_split_ex=True),
                encode_column(cols_data["rprices"], allow_split_ex=True),
                encode_column(cols_data["bflags"], allow_split_ex=True),
                encode_column(cols_data["ev_status"], allow_split_ex=True),
                encode_column(cols_data["ref_p"], allow_split_ex=True),
                encode_column(cols_data["sd_ref"], allow_split_ex=True),
                encode_column(cols_data["sd_pct_ex"], allow_split_ex=True),
                encode_column(cols_data["sd_amt_ex"], allow_split_ex=True),
                encode_column(cols_data["d_pct_ex"], allow_split_ex=True),
                encode_column(cols_data["d_amt_ex"], allow_split_ex=True),
                encode_column(cols_data["pdir"], allow_split_ex=True),
                encode_column(cols_data["pchg_amt"], allow_split_ex=True),
                encode_column(cols_data["pchg_pct"], allow_split_ex=True),
                encode_column(cols_data["ar_ref"], allow_split_ex=True),
                encode_column(cols_data["ar_pct"], allow_split_ex=True),
                encode_column(cols_data["ar_amt"], allow_split_ex=True),
                encode_column(cols_data["ar_cnt"], allow_split_ex=True),
                encode_column(cols_data["vd_pct_ex"], allow_split_ex=True),
                encode_column(cols_data["cw_disp"], allow_split_ex=True),
                encode_column(cols_data["cw_npromo"], allow_split_ex=True),
                encode_column(cols_data["cw_avail"], allow_split_ex=True),
                encode_column(cols_data["cw_clabel"], allow_split_ex=True),
                encode_column(cols_data["cw_puuid"], allow_split_ex=True),
                encode_column(cols_data["cw_cuuid"], allow_split_ex=True),
                sec_combos,
                encode_column(cols_data["cw_secs"], allow_split_ex=True),
                encode_column(cols_data["cw_subsecs"], allow_split_ex=True),
                encode_column(cols_data["cw_extra"], allow_split_ex=True),
            ]
            chunk_recs.append([[st_first, st_last, st_open, st_status, st_mstreak], cols_packed])

            if ph_items:
                h_idx_pos = len(hist_records)
                hist_chunk_coords[store_id] = (h_idx_pos // HISTORY_CHUNK_SIZE + 1, h_idx_pos % HISTORY_CHUNK_SIZE)
                ph_items.sort(key=lambda item: item[0])
                shop_masks = []
                mask_map = {}
                ords, nvars, mids, menus = [], [], [], []
                ex_m, ex_p, ex_buy, ex_free, ex_raw = [], [], [], [], []
                for new_ord, variants, cur_p in ph_items:
                    ords.append(new_ord)
                    nvars.append(len(variants))
                    for fields, mask in variants:
                        m_trim = bytes(mask).rstrip(b"\x00")
                        if m_trim not in mask_map:
                            mask_map[m_trim] = len(shop_masks)
                            shop_masks.append(m_trim)
                        mids.append(mask_map[m_trim])
                        menu, kind, buy, free, received, original, payable = fields
                        if kind == 0 and buy == 1 and free == 0 and received == 1 and original == menu and payable == menu:
                            menus.append(None if menu == cur_p else compact_num_enc(menu))
                        elif kind == 1 and received == buy + free and original == menu * received and payable == menu * buy:
                            menus.append(-1)
                            ex_m.append(None if menu == cur_p else compact_num_enc(menu))
                            ex_buy.append(buy)
                            ex_free.append(free)
                        elif kind == 2 and buy == 1 and free == 0 and received == 1 and original == menu:
                            menus.append(-2)
                            ex_m.append(None if menu == cur_p else compact_num_enc(menu))
                            ex_p.append(compact_num_enc(payable))
                        else:
                            menus.append(-3)
                            ex_raw.append([menu, kind, buy, free, received, original, payable])
                hist_records.append([
                    shop_masks,
                    encode_column(ords, allow_split_ex=True),
                    encode_column(nvars, allow_split_ex=True),
                    encode_column(mids, allow_split_ex=True),
                    encode_column(menus, allow_split_ex=True),
                    encode_column(ex_m, allow_split_ex=True),
                    encode_column(ex_p, allow_split_ex=True),
                    encode_column(ex_buy, allow_split_ex=True),
                    encode_column(ex_free, allow_split_ex=True),
                    ex_raw,
                ])

        shop_chunks_raw.append([
            pack_uuids_122(chunk_seq_uuids),
            pack_uuids_122(chunk_rep_uuids),
            front_encode_bytes([adaptive_cjk_encode(d, c1_chars, c2_chars) for d in chunk_descs]),
            chunk_recs,
        ])

    return (
        shop_chunks_raw,
        hist_records,
        shop_chunk_coords,
        hist_chunk_coords,
        shared_uuid_list,
        shared_desc_list,
        c1_chars,
        c2_chars,
        active_entries,
    )


def _build_frontend_index_v3(
    src: _OverlaySource,
    pools: _TokenPools,
    shop_chunk_coords: dict[int, tuple[int, int]],
    hist_chunk_coords: dict[int, tuple[int, int]],
    active_entries: list,
) -> tuple[dict, int]:
    tok = pools.tok_or_neg1
    ordered_by_sid = {int(s[0]): sprods for _, _, _, s, sprods in active_entries}
    searchable_total = 0

    head_ids, head_first, head_last, head_total_menu = [], [], [], []
    head_addr, head_url_rem = [], []
    head_sc_id, head_sc_pos, head_hc_id, head_hc_pos = [], [], [], []

    flat_counts = []
    flat_names_d, flat_cats_d, flat_pids = [], [], []
    flat_flags, flat_listed = bytearray(), bytearray()
    dpct_ex_idx, dpct_ex_val = [], []
    dsav_ex_idx, dsav_ex_val = [], []
    vpct_ex_idx, vpct_ex_val = [], []
    global_i = prev_dp = prev_ds = prev_vp = 0
    first_eq_listed = True

    for s in src.f_shops:
        store_id = int(s[0])
        sid_bytes = src.store_rows[store_id]
        _, prows = src.raw_stores[sid_bytes]
        sprods = ordered_by_sid.get(store_id, [])
        searchable_total += len(sprods)
        sc_id, sc_pos = shop_chunk_coords.get(store_id, (0, 0))
        hc_id, hc_pos = hist_chunk_coords.get(store_id, (0, 0))

        head_ids.append(store_id)
        head_first.append(tok(s[9], pools.ts_map))
        head_last.append(tok(s[10], pools.ts_map))
        head_total_menu.append(len(s[11]))
        head_addr.append(s[12])
        head_url_rem.append(_encode_store_url(s[13], s[1], sid_bytes))
        head_sc_id.append(sc_id)
        head_sc_pos.append(sc_pos)
        head_hc_id.append(hc_id)
        head_hc_pos.append(hc_pos)

        flat_counts.append(len(sprods))
        prev_name = 0
        prev_cat = 0
        for p in sprods:
            r = prows[int(p[0])]
            nm = tok(src.get_p(r, "product_name"), pools.name_map)
            ct = tok(src.get_p(r, "category"), pools.cat_map)
            flat_names_d.append(nm - prev_name)
            flat_cats_d.append(ct - prev_cat)
            prev_name, prev_cat = nm, ct
            flat_pids.append(pools.pid_remap[int(p[3])])

            ev = src.get_p(r, "price_evidence_status")
            mq_eff = src.get_p(r, "menu_quote_effective_price")
            vd_pct = src.get_p(r, "verified_discount_pct")
            is_vmenu = (ev == "VERIFIED_MENU")
            has_vprice = bool(is_vmenu and mq_eff is not None and float(mq_eff) > 0)

            flag_byte = (
                (int(p[4]) & 15)
                | ((1 if p[8] else 0) << 4)
                | ((1 if p[9] else 0) << 5)
                | ((1 if p[10] else 0) << 6)
                | ((1 if has_vprice else 0) << 7)
            )
            flat_flags.append(flag_byte)
            listed_t = tok(p[7], pools.ts_map)
            flat_listed.append(listed_t)
            if first_eq_listed and tok(src.get_p(r, "first_seen"), pools.ts_map) != listed_t:
                first_eq_listed = False

            dpct_v = num_enc(p[5])
            if dpct_v != 0:
                dpct_ex_idx.append(global_i - prev_dp)
                prev_dp = global_i
                dpct_ex_val.append(dpct_v)
            dsav_v = num_enc(p[6])
            if dsav_v != 0:
                dsav_ex_idx.append(global_i - prev_ds)
                prev_ds = global_i
                dsav_ex_val.append(dsav_v)
            vpct_v = num_enc(vd_pct) if (p[9] and is_vmenu and vd_pct is not None and float(vd_pct) > 0) else 0
            if vpct_v != 0:
                vpct_ex_idx.append(global_i - prev_vp)
                prev_vp = global_i
                vpct_ex_val.append(vpct_v // 100 if (type(vpct_v) is int and vpct_v % 100 == 0) else [vpct_v])

            global_i += 1

    index_obj = {
        "v": 3,
        "first_eq_listed": first_eq_listed,
        "ts": pools.sorted_ts,
        "ptype": pools.sorted_ptype,
        "ev": pools.sorted_ev,
        "pdir": pools.sorted_pdir,
        "avail": pools.sorted_avail,
        "npromo": pools.sorted_npromo,
        "clabel": pools.sorted_clabel,
        "heads": [
            head_ids, head_first, head_last, head_total_menu, head_addr,
            head_url_rem, head_sc_id, head_sc_pos, head_hc_id, head_hc_pos,
        ],
        "counts": flat_counts,
        "names": zigzag_leb128_encode(flat_names_d),
        "cats": zigzag_leb128_encode(flat_cats_d),
        "pids": leb128_encode(flat_pids),
        "flags": bytes(flat_flags),
        "listed": col_encode(list(flat_listed), allow_split_ex=True),
        "dpct": [leb128_encode(dpct_ex_idx), dpct_ex_val],
        "dsav": [leb128_encode(dsav_ex_idx), dsav_ex_val],
        "vpct": [leb128_encode(vpct_ex_idx), vpct_ex_val],
    }
    return index_obj, searchable_total


def _write_compacted_sqlite(
    file: Path,
    price_rows: dict[int, tuple[int, int, int, str]],
    pid_remap: dict[int, int],
    index_payload: bytes | dict[str, bytes],
    dict_entries: dict[str, bytes],
    uuid_chunk_blobs: list[bytes],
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
                  uuid BLOB NOT NULL,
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
                  promotion TEXT NOT NULL
                );
                CREATE TABLE relational_frontend_index(key TEXT PRIMARY KEY, payload BLOB NOT NULL) WITHOUT ROWID;
                CREATE TABLE dictionary(key TEXT PRIMARY KEY, payload BLOB NOT NULL) WITHOUT ROWID;
                CREATE TABLE uuid_chunks(id INTEGER PRIMARY KEY, payload BLOB NOT NULL);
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
            if isinstance(index_payload, dict):
                out.executemany("INSERT INTO relational_frontend_index VALUES(?, ?)",
                                sorted(index_payload.items()))
            else:
                out.execute("INSERT INTO relational_frontend_index VALUES('shops', ?)", (index_payload,))
            for k, blob in sorted(dict_entries.items()):
                out.execute("INSERT INTO dictionary VALUES(?, ?)", (k, blob))
            for idx, blob in enumerate(uuid_chunk_blobs, 1):
                out.execute("INSERT INTO uuid_chunks VALUES(?, ?)", (idx, blob))
            for idx, blob in enumerate(shop_chunk_blobs, 1):
                out.execute("INSERT INTO shop_chunks VALUES(?, ?)", (idx, blob))
            for idx, blob in enumerate(hist_chunk_blobs, 1):
                out.execute("INSERT INTO history_chunks VALUES(?, ?)", (idx, blob))
            for k, v in sorted(meta_rows.items()):
                out.execute(
                    "INSERT INTO relational_meta VALUES(?, ?)",
                    (k, json.dumps(v, ensure_ascii=False, sort_keys=True)),
                )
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
    (
        shop_chunks_raw,
        hist_records,
        shop_chunk_coords,
        hist_chunk_coords,
        shared_uuid_list,
        shared_desc_list,
        c1_chars,
        c2_chars,
        active_entries,
    ) = _pack_v3_records(loaded, pools)
    index_obj, searchable_total = _build_frontend_index_v3(
        loaded, pools, shop_chunk_coords, hist_chunk_coords, active_entries
    )
    index_payload = enc.compress(_pack(index_obj))

    dict_entries = {
        "__cjk": enc.compress(_pack([c1_chars, c2_chars])),
        "product_name": enc.compress(_pack(
            front_encode_bytes([adaptive_cjk_encode(s, c1_chars, c2_chars) for s in pools.sorted_names])
        )),
        "category": enc.compress(_pack(
            front_encode_bytes([adaptive_cjk_encode(s, c1_chars, c2_chars) for s in pools.sorted_cats])
        )),
        "shared_descs": enc.compress(_pack(
            front_encode_bytes([adaptive_cjk_encode(s, c1_chars, c2_chars) for s in shared_desc_list])
        )),
        "__crawl_batches": enc.compress(_pack(loaded.dicts["__crawl_batches"])),
        "__batch_keys": enc.compress(_pack(loaded.dicts["__batch_keys"])),
        "__metadata": enc.compress(_pack(loaded.dicts["__metadata"])),
    }
    uuid_chunk_blobs = [
        enc.compress(_pack(pack_uuids_122(shared_uuid_list[i:i + UUID_CHUNK_SIZE])))
        for i in range(0, len(shared_uuid_list), UUID_CHUNK_SIZE)
    ]
    shop_chunk_blobs = [enc.compress(_pack(chunk)) for chunk in shop_chunks_raw]
    hist_chunk_blobs = [
        enc.compress(_pack(hist_records[i:i + HISTORY_CHUNK_SIZE]))
        for i in range(0, len(hist_records), HISTORY_CHUNK_SIZE)
    ]

    meta_rows = dict(loaded.meta_rows)
    counts = dict(meta_rows["counts"])
    counts["prices"] = len(pools.pid_remap)
    counts["searchable_links"] = searchable_total
    counts["frontend_index_bytes"] = len(index_payload)
    counts["uuid_chunks"] = len(uuid_chunk_blobs)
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
        uuid_chunk_blobs,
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
        "uuid_chunks": len(uuid_chunk_blobs),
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


def _decode_dict_strings(dict_rows: dict[str, bytes], dec: zstd.ZstdDecompressor):
    if "__cjk" in dict_rows:
        c1_chars, c2_chars = _unpack(dec.decompress(dict_rows["__cjk"]))
        names = [
            adaptive_cjk_decode(b, c1_chars, c2_chars)
            for b in front_decode_bytes(_unpack(dec.decompress(dict_rows["product_name"])))
        ]
        cats = [
            adaptive_cjk_decode(b, c1_chars, c2_chars)
            for b in front_decode_bytes(_unpack(dec.decompress(dict_rows["category"])))
        ]
        return names, cats
    names_obj = _unpack(dec.decompress(dict_rows["product_name"]))
    cats_obj = _unpack(dec.decompress(dict_rows["category"]))
    names = front_decode_utf8(names_obj[1]) if isinstance(names_obj, list) and len(names_obj) == 2 and names_obj[0] == 1 else names_obj
    cats = front_decode_utf8(cats_obj[1]) if isinstance(cats_obj, list) and len(cats_obj) == 2 and cats_obj[0] == 1 else cats_obj
    return names, cats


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

    names, cats = _decode_dict_strings(dict_rows, dec)

    rows = db.execute("SELECT payload FROM relational_frontend_index WHERE key='shops'").fetchall()
    if len(rows) != 1:
        raise ValueError("No canonical compressed product inventory")
    idx = _unpack(dec.decompress(rows[0][0]))
    if not isinstance(idx, dict) or idx.get("v") not in (2, 3):
        raise ValueError("Invalid compact-web-v2 frontend index envelope")

    prices = {row[0] for row in db.execute("SELECT id FROM relational_prices")}
    store_ids = {row[0] for row in db.execute("SELECT id FROM relational_stores")}
    hist_chunk_counts = {
        int(cid): len(_unpack(dec.decompress(blob)))
        for cid, blob in db.execute("SELECT id, payload FROM history_chunks")
    }

    if idx.get("v") == 2:
        shops = idx.get("shops", [])
        if len(shops) != counts.get("stores"):
            raise ValueError("Compressed store count mismatch")
        total_links = sum(int(s[0][11]) for s in shops)
        searchable_links = sum(int(s[1][0]) for s in shops)
        if total_links != counts.get("links") or searchable_links != counts.get("searchable_links"):
            raise ValueError("Compressed product inventory count mismatch")
        if {int(s[0][0]) for s in shops} != store_ids:
            raise ValueError("Compressed product store IDs differ from SQL stores")
        shop_chunk_counts = {
            int(cid): len(_unpack(dec.decompress(blob)))
            for cid, blob in db.execute("SELECT id, payload FROM shop_chunks")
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
        return

    # v3 validation
    heads = idx["heads"]
    sids = heads[0]
    if len(sids) != counts.get("stores"):
        raise ValueError("Compressed store count mismatch")
    if {int(sid) for sid in sids} != store_ids:
        raise ValueError("Compressed product store IDs differ from SQL stores")
    item_counts = idx["counts"]
    total_links = sum(int(x) for x in heads[3])
    searchable_links = sum(int(x) for x in item_counts)
    if total_links != counts.get("links") or searchable_links != counts.get("searchable_links"):
        raise ValueError("Compressed product inventory count mismatch")

    shop_chunk_counts = {
        int(cid): len(_unpack(dec.decompress(blob))[3])
        for cid, blob in db.execute("SELECT id, payload FROM shop_chunks")
    }
    uuid_chunk_rows = list(db.execute("SELECT id, payload FROM uuid_chunks ORDER BY id"))
    if (len(uuid_chunk_rows) != counts.get("uuid_chunks")
            or len(shop_chunk_counts) != counts.get("shop_chunks")
            or len(hist_chunk_counts) != counts.get("history_chunks")):
        raise ValueError("Chunk table count mismatch")

    names_d = zigzag_leb128_decode(idx["names"], searchable_links)
    cats_d = zigzag_leb128_decode(idx["cats"], searchable_links)
    pids = leb128_decode(idx["pids"], searchable_links)

    off = 0
    for i, n in enumerate(item_counts):
        sc_id, sc_pos = int(heads[6][i]), int(heads[7][i])
        hc_id, hc_pos = int(heads[8][i]), int(heads[9][i])
        if n > 0:
            if sc_id not in shop_chunk_counts or not (0 <= sc_pos < shop_chunk_counts[sc_id]):
                raise ValueError("Invalid shop_chunks pointer")
            if hc_id != 0 and (hc_id not in hist_chunk_counts or not (0 <= hc_pos < hist_chunk_counts[hc_id])):
                raise ValueError("Invalid history_chunks pointer")
            nm = 0
            ct = 0
            for j in range(n):
                nm += names_d[off + j]
                ct += cats_d[off + j]
                if nm >= len(names) or nm < -1:
                    raise ValueError("Out-of-bounds product_name token")
                if ct >= len(cats) or ct < -1:
                    raise ValueError("Out-of-bounds category token")
                if pids[off + j] not in prices:
                    raise ValueError("Missing SQL price referenced by product")
        off += n
