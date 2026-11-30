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
import json
from pathlib import Path
import sqlite3
import uuid

import msgpack
import zstandard as zstd

from compact_payload import PayloadCodec, KEY as PAYLOAD_KEY
from compact_templates import Templates

INVENTORY_SOURCE = "compact-web-v2"
URL_PREFIX = "https://www.ubereats.com/tw/store/"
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


def _pack(value) -> bytes:
    return msgpack.packb(value, use_bin_type=True)


def _unpack(raw: bytes):
    return msgpack.unpackb(raw, raw=False, strict_map_key=False)


def num_enc(value):
    if value is None:
        return None
    f = float(value)
    if f == 0.0:
        return 0
    c = round(f * 100)
    if c / 100.0 == f:
        return int(c)
    return [f]


def num_dec(value):
    if value is None:
        return None
    if isinstance(value, list):
        return float(value[0])
    return value / 100.0


def short_url_enc(url):
    if url is None:
        return None
    s = str(url)
    if s == "":
        return ""
    if s.startswith(URL_PREFIX) and len(s) > len(URL_PREFIX) and not s[len(URL_PREFIX):].startswith("!"):
        return s[len(URL_PREFIX):]
    return "!" + s


def short_url_dec(val):
    if val is None:
        return None
    if val == "":
        return ""
    if val.startswith("!"):
        return val[1:]
    return URL_PREFIX + val


def uuid_bytes_or_str(val):
    if val is None:
        return None
    if isinstance(val, bytes):
        return val
    s = str(val)
    try:
        u = uuid.UUID(s)
        if str(u) == s.lower():
            return u.bytes
    except (ValueError, AttributeError):
        pass
    return s


def uuid_to_str(val):
    if val is None:
        return None
    if isinstance(val, (bytes, bytearray, memoryview)):
        b = bytes(val)
        if len(b) == 16:
            return str(uuid.UUID(bytes=b))
        return b.hex()
    return str(val)


def front_encode_utf8(strings: list[str]) -> list:
    prefixes = bytearray()
    big_prefixes = []
    lengths = []
    chunks = []
    prev = b""
    for s in strings:
        cur = s.encode("utf-8")
        limit = min(len(prev), len(cur))
        n = 0
        while n < limit and prev[n] == cur[n]:
            n += 1
        if n < 255:
            prefixes.append(n)
        else:
            prefixes.append(255)
            big_prefixes.append(n)
        suf = cur[n:]
        lengths.append(len(suf))
        chunks.append(suf)
        prev = cur
    return [bytes(prefixes), big_prefixes, col_encode(lengths), b"".join(chunks)]


def front_decode_utf8(encoded: list) -> list[str]:
    prefixes, big_prefixes, len_col, suffix_bytes = encoded
    count = len(prefixes)
    lengths = col_decode(len_col, count)
    out = []
    prev = b""
    big_idx = 0
    offset = 0
    for i in range(count):
        p = prefixes[i]
        if p == 255:
            p = big_prefixes[big_idx]
            big_idx += 1
        slen = lengths[i]
        cur = prev[:p] + suffix_bytes[offset:offset + slen]
        offset += slen
        out.append(cur.decode("utf-8"))
        prev = cur
    if offset != len(suffix_bytes) or big_idx != len(big_prefixes):
        raise ValueError("Corrupted front-coded UTF-8 dictionary")
    return out


def col_encode(values: list) -> list:
    n = len(values)
    if n == 0:
        return [0, []]
    first_wire = _pack(values[0])
    if all(_pack(v) == first_wire for v in values):
        return [1, values[0]]
    options = [[0, values]]
    if all(type(x) is int for x in values):
        options.append([2, [values[0]] + [b - a for a, b in zip(values, values[1:])]])
        if all(0 <= x <= 255 for x in values):
            options.append([5, bytes(values)])
        if all(0 <= x <= 1 for x in values):
            bits = bytearray((n + 7) // 8)
            for i, v in enumerate(values):
                if v:
                    bits[i >> 3] |= 1 << (i & 7)
            options.append([3, bytes(bits)])
    counts = Counter(_pack(v) for v in values)
    top_wire, top_count = counts.most_common(1)[0]
    if top_count > n // 2:
        default_val = _unpack(top_wire)
        exceptions = [[i, v] for i, v in enumerate(values) if _pack(v) != top_wire]
        options.append([4, [default_val, exceptions]])
    best = min(options, key=lambda candidate: len(_pack(candidate)))
    if _pack(col_decode(best, n)) != _pack(values):
        raise ValueError("Columnar round-trip mismatch")
    return best


def col_decode(col: list, count: int) -> list:
    kind, payload = col
    if kind == 0:
        if len(payload) != count:
            raise ValueError("Raw column length mismatch")
        return list(payload)
    if kind == 1:
        return [payload] * count
    if kind == 2:
        if len(payload) != count:
            raise ValueError("Delta column length mismatch")
        out = []
        acc = 0
        for d in payload:
            acc += d
            out.append(acc)
        return out
    if kind == 3:
        raw = bytes(payload)
        return [(raw[i >> 3] >> (i & 7)) & 1 for i in range(count)]
    if kind == 4:
        default_val, exceptions = payload
        out = [default_val] * count
        for idx, val in exceptions:
            out[idx] = val
        return out
    if kind == 5:
        raw = bytes(payload)
        if len(raw) != count:
            raise ValueError("Byte column length mismatch")
        return list(raw)
    raise ValueError(f"Unknown column encoding kind: {kind}")


def opt_cw_enc(cw: dict, key: str, transform=None):
    if key not in cw:
        return -1
    val = cw[key]
    if val is None:
        return -2
    return transform(val) if transform else val


def pack_serving_sqlite(path: str | Path, *, zstd_level: int = 22) -> dict:
    """Compact an overlay-v9 SQLite candidate in-place into compact-web-v2."""
    file = Path(path)
    dec = zstd.ZstdDecompressor()
    enc = zstd.ZstdCompressor(level=zstd_level, write_content_size=True)

    with contextlib.closing(sqlite3.connect(file)) as db:
        meta_rows = {k: json.loads(v) for k, v in db.execute("SELECT key, value FROM relational_meta")}
        if meta_rows.get("format") != "foodradar-relational-overlay-v9":
            raise ValueError("Unsupported overlay format")
        if meta_rows.get("inventory_materialized"):
            raise ValueError("Refusing to compact materialized ad-hoc SQL database")
        if meta_rows.get("inventory_source") == INVENTORY_SOURCE:
            return {"already_compacted": True, "bytes": file.stat().st_size,
                    "product_links": meta_rows["counts"]["links"]}

        raw_dicts = dict(db.execute("SELECT key, payload FROM dictionary").fetchall())
        trained_raw = _unpack(dec.decompress(raw_dicts[PAYLOAD_KEY])) if PAYLOAD_KEY in raw_dicts else None
        codec = PayloadCodec(trained_raw)
        d = {k: _unpack(dec.decompress(v)) for k, v in raw_dicts.items() if k != PAYLOAD_KEY}
        templates = Templates(d)
        scols = d["__store_columns"]
        pcols = d["__product_columns"]
        ck_names = d.get("catalog_key", [])

        def decode_cw(val):
            if not val:
                return {}
            return {
                ck_names[k_idx]: json.loads(d["catalog:" + ck_names[k_idx]][v_idx])
                for k_idx, v_idx in val
            }

        def dec_col(col, val):
            if val is None:
                return None
            if col.endswith("_uuid"):
                return val
            if col == "catalog_web":
                return decode_cw(val)
            if col in d and isinstance(val, int) and not isinstance(val, bool):
                return d[col][val]
            return val

        f_blob = db.execute("SELECT payload FROM relational_frontend_index WHERE key='shops'").fetchone()
        if not f_blob:
            raise ValueError("Missing relational_frontend_index shops")
        f_shops = _unpack(dec.decompress(f_blob[0]))
        store_rows = {int(r[0]): bytes(r[1]) for r in db.execute("SELECT id, uuid FROM relational_stores")}
        price_rows = {
            int(r[0]): (int(r[1]), int(r[2]), int(r[3]), str(r[4]))
            for r in db.execute("SELECT id, original_cents, effective_cents, quantity, promotion FROM relational_prices")
        }
        raw_stores = {}
        for sid, blob in db.execute("SELECT store, payload FROM shop_state"):
            header, rows = codec.unpack(blob)
            raw_stores[bytes(sid)] = (header, templates.rows(rows))
        raw_ph = {}
        for sid, blob in db.execute("SELECT store, payload FROM price_history"):
            raw_ph[bytes(sid)] = dict(codec.unpack(blob))

    # Pass 1: Collect string & enum pools across active searchable products
    used_names = set()
    used_cats = set()
    ts_pool = set()
    ptype_pool = set()
    ev_pool = set()
    pdir_pool = set()
    avail_pool = set()
    npromo_pool = set()
    clabel_pool = set()
    rprices_pool = set()
    price_freq = Counter()

    p_idx = {c: i for i, c in enumerate(pcols)}
    s_idx = {c: i for i, c in enumerate(scols)}

    def get_p(r, cname, default=None):
        return dec_col(cname, r[p_idx[cname]]) if cname in p_idx else default

    def get_s(h, cname, default=None):
        return dec_col(cname, h[s_idx[cname]]) if cname in s_idx else default

    for s in f_shops:
        sid = store_rows[int(s[0])]
        header, prows = raw_stores[sid]
        for v in (s[9], s[10], get_s(header, "first_seen"), get_s(header, "last_seen")):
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
            nm = get_p(r, "product_name")
            ct = get_p(r, "category")
            if nm is not None:
                used_names.add(str(nm))
            if ct is not None:
                used_cats.add(str(ct))
            for tc in ("first_seen", "last_seen", "listing_started_at"):
                tv = get_p(r, tc)
                if tv is not None:
                    ts_pool.add(str(tv))
            for pc_name in ("promo_type", "menu_quote_promo_type"):
                pv = get_p(r, pc_name)
                if pv is not None:
                    ptype_pool.add(str(pv))
            ev = get_p(r, "price_evidence_status")
            if ev is not None:
                ev_pool.add(str(ev))
            pd = get_p(r, "price_direction")
            if pd is not None:
                pdir_pool.add(str(pd))
            rp = get_p(r, "recent_prices")
            if rp is not None:
                rprices_pool.add(str(rp))
            cw = get_p(r, "catalog_web") or {}
            if cw.get("availability_state") is not None:
                avail_pool.add(str(cw["availability_state"]))
            if cw.get("native_promo_type") is not None:
                npromo_pool.add(str(cw["native_promo_type"]))
            if cw.get("cart_promo_label") is not None:
                clabel_pool.add(str(cw["cart_promo_label"]))

    sorted_names = sorted(used_names)
    name_map = {v: i for i, v in enumerate(sorted_names)}
    sorted_cats = sorted(used_cats)
    cat_map = {v: i for i, v in enumerate(sorted_cats)}
    sorted_ts = sorted(ts_pool)
    ts_map = {v: i for i, v in enumerate(sorted_ts)}
    sorted_ptype = sorted(ptype_pool)
    ptype_map = {v: i for i, v in enumerate(sorted_ptype)}
    sorted_ev = sorted(ev_pool)
    ev_map = {v: i for i, v in enumerate(sorted_ev)}
    sorted_pdir = sorted(pdir_pool)
    pdir_map = {v: i for i, v in enumerate(sorted_pdir)}
    sorted_avail = sorted(avail_pool)
    avail_map = {v: i for i, v in enumerate(sorted_avail)}
    sorted_npromo = sorted(npromo_pool)
    npromo_map = {v: i for i, v in enumerate(sorted_npromo)}
    sorted_clabel = sorted(clabel_pool)
    clabel_map = {v: i for i, v in enumerate(sorted_clabel)}
    sorted_rprices = sorted(rprices_pool)
    rprices_map = {v: i for i, v in enumerate(sorted_rprices)}

    ordered_old_pids = [pid for pid, _ in price_freq.most_common()]
    if not ordered_old_pids and price_rows:
        ordered_old_pids = [min(price_rows)]
    pid_remap = {old: new for new, old in enumerate(ordered_old_pids, 1)}

    def tok_or_neg1(val, mapping):
        return -1 if val is None else mapping[str(val)]

    # Pass 2: Prioritize >=30% 7-day deal stores in Chunk 1 for fast homepage load
    active_entries = []
    for shop_idx, s in enumerate(f_shops):
        sprods = [p for p in s[11] if s[8] and (int(p[4]) & 1)]
        if not sprods:
            continue
        max_deal30 = max((float(p[5] or 0) for p in sprods if (int(p[4]) & 2) and float(p[5] or 0) >= 30), default=0.0)
        has_promo_or_new = any(p[10] or p[8] for p in sprods)
        priority_tier = 0 if max_deal30 >= 30 else (1 if has_promo_or_new else 2)
        active_entries.append((priority_tier, -max_deal30, shop_idx, s, sprods))

    active_entries.sort(key=lambda x: (x[0], x[1], x[2]))

    shop_chunk_coords = {}
    hist_chunk_coords = {}
    shop_records = []
    hist_records = []

    for _, _, _, s, sprods in active_entries:
        store_id = int(s[0])
        sid = store_rows[store_id]
        header, prows = raw_stores[sid]
        ph_map = raw_ph[sid]
        store_order_url = get_s(header, "order_url")

        st_first = tok_or_neg1(get_s(header, "first_seen"), ts_map)
        st_last = tok_or_neg1(get_s(header, "last_seen"), ts_map)
        st_open = get_s(header, "is_open", 1)
        st_status = 1 if get_s(header, "status") == "active" else 0
        st_mstreak = int(get_s(header, "missing_streak", 0) or 0)

        local_uuids = []
        local_uuid_map = {}

        def intern_uuid(val):
            u = uuid_bytes_or_str(val)
            if u not in local_uuid_map:
                local_uuid_map[u] = len(local_uuids)
                local_uuids.append(u)
            return local_uuid_map[u]

        puuids = []
        cols_data = defaultdict(list)
        ph_items = []

        for new_ord, p in enumerate(sprods):
            old_ord = int(p[0])
            r = prows[old_ord]

            cw = get_p(r, "catalog_web") or {}
            puuids.append(uuid_bytes_or_str(get_p(r, "product_uuid")))
            cols_data["desc"].append(get_p(r, "description"))
            p_price = get_p(r, "price")
            p_eff = get_p(r, "effective_price")
            cols_data["price"].append(num_enc(p_price))
            # Encode effective_price as None when identical to price (most rows!)
            if p_eff == p_price:
                cols_data["eff_p"].append(None)
            elif p_eff is None:
                cols_data["eff_p"].append(-1)
            else:
                cols_data["eff_p"].append([num_enc(p_eff)])

            cols_data["qty"].append(get_p(r, "quantity"))
            cols_data["ptype"].append(tok_or_neg1(get_p(r, "promo_type"), ptype_map))

            p_url = get_p(r, "order_url")
            if p_url == store_order_url:
                cols_data["order_url"].append(None)
            elif p_url is None:
                cols_data["order_url"].append([0])
            else:
                cols_data["order_url"].append(short_url_enc(p_url))

            cols_data["first"].append(tok_or_neg1(get_p(r, "first_seen"), ts_map))
            cols_data["last"].append(tok_or_neg1(get_p(r, "last_seen"), ts_map))
            cols_data["listed"].append(tok_or_neg1(get_p(r, "listing_started_at"), ts_map))
            cols_data["mstreak"].append(int(get_p(r, "missing_streak", 0) or 0))
            cols_data["rprices"].append(tok_or_neg1(get_p(r, "recent_prices"), rprices_map))

            cw_avail_flag = 0 if "is_available" not in cw else (1 if cw["is_available"] is True else (2 if cw["is_available"] is False else 3))
            cw_sold_flag = 0 if "is_sold_out" not in cw else (1 if cw["is_sold_out"] is True else (2 if cw["is_sold_out"] is False else 3))
            bflags = (
                (1 if get_p(r, "status") == "active" else 0)
                | ((1 if int(get_p(r, "is_open") or 0) == 1 else 0) << 1)
                | ((1 if int(get_p(r, "delivery_available") or 0) == 1 else 0) << 2)
                | ((1 if int(get_p(r, "is_price_drop") or 0) == 1 else 0) << 3)
                | ((1 if int(get_p(r, "seven_day_is_price_deal") or 0) == 1 else 0) << 4)
                | ((1 if int(get_p(r, "archive_is_price_deal") or 0) == 1 else 0) << 5)
                | (cw_avail_flag << 6)
                | (cw_sold_flag << 8)
                | ((1 if int(get_p(r, "is_price_deal") or 0) == 1 else 0) << 10)
                | ((1 if int(get_p(r, "price_novel_vs_previous_3") or 0) == 1 else 0) << 11)
            )
            cols_data["bflags"].append(bflags)
            cols_data["ev_status"].append(tok_or_neg1(get_p(r, "price_evidence_status"), ev_map))
            cols_data["ref_p"].append(num_enc(get_p(r, "reference_price")))
            cols_data["d_amt"].append(num_enc(get_p(r, "discount_amount", 0.0)))
            cols_data["d_pct"].append(num_enc(get_p(r, "discount_pct", 0.0)))
            cols_data["pdir"].append(tok_or_neg1(get_p(r, "price_direction"), pdir_map))
            cols_data["pchg_amt"].append(num_enc(get_p(r, "price_change_amount")))
            cols_data["pchg_pct"].append(num_enc(get_p(r, "price_change_percent")))
            cols_data["sd_ref"].append(num_enc(get_p(r, "seven_day_reference_price")))
            cols_data["sd_pct"].append(num_enc(get_p(r, "seven_day_discount_pct")))
            cols_data["sd_amt"].append(num_enc(get_p(r, "seven_day_discount_amount")))
            cols_data["ar_ref"].append(num_enc(get_p(r, "archive_reference_price")))
            cols_data["ar_pct"].append(num_enc(get_p(r, "archive_discount_pct")))
            cols_data["ar_amt"].append(num_enc(get_p(r, "archive_discount_amount")))
            cols_data["ar_cnt"].append(int(get_p(r, "archive_evidence_count") or 0))
            cols_data["mq_p"].append(num_enc(get_p(r, "menu_quote_price")))
            cols_data["mq_eff"].append(num_enc(get_p(r, "menu_quote_effective_price")))
            cols_data["mq_ptype"].append(tok_or_neg1(get_p(r, "menu_quote_promo_type"), ptype_map))
            cols_data["mq_qty"].append(get_p(r, "menu_quote_quantity"))
            cols_data["vd_pct"].append(num_enc(get_p(r, "verified_discount_pct")))

            cols_data["cw_disp"].append(opt_cw_enc(cw, "display_original_price_cents", lambda v: [v]))
            cols_data["cw_npromo"].append(opt_cw_enc(cw, "native_promo_type", lambda v: npromo_map[str(v)]))
            cols_data["cw_avail"].append(opt_cw_enc(cw, "availability_state", lambda v: avail_map[str(v)]))
            cols_data["cw_clabel"].append(opt_cw_enc(cw, "cart_promo_label", lambda v: clabel_map[str(v)]))
            cols_data["cw_puuid"].append(opt_cw_enc(cw, "promotion_uuid", intern_uuid))
            cols_data["cw_cuuid"].append(opt_cw_enc(cw, "cart_campaign_uuid", intern_uuid))
            sec_enc = opt_cw_enc(cw, "section_uuids", lambda arr: [intern_uuid(u) for u in arr])
            cols_data["cw_secs"].append(sec_enc)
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
                v_list = []
                for fields, mask in ph_map[old_ord]:
                    menu, kind, buy, free, received, original, payable = fields
                    m_trim = bytes(mask).rstrip(b"\x00")
                    if kind == 0 and buy == 1 and free == 0 and received == 1 and original == menu and payable == menu:
                        f_enc = menu
                    elif kind == 1 and received == buy + free and original == menu * received and payable == menu * buy:
                        f_enc = [1, menu, buy, free]
                    else:
                        f_enc = [2, menu, kind, buy, free, received, original, payable]
                    v_list.append([f_enc, m_trim])
                ph_items.append([new_ord, v_list])

        if all(isinstance(u, bytes) and len(u) == 16 for u in puuids):
            puuid_pack = [0, b"".join(puuids)]
        else:
            puuid_pack = [1, puuids]

        if all(isinstance(u, bytes) and len(u) == 16 for u in local_uuids):
            luuid_pack = [0, b"".join(local_uuids)]
        else:
            luuid_pack = [1, local_uuids]

        encoded_cols = [puuid_pack, luuid_pack] + [col_encode(cols_data[k]) for k in DETAIL_COLUMNS]
        s_idx_pos = len(shop_records)
        shop_chunk_coords[store_id] = (s_idx_pos // SHOP_CHUNK_SIZE + 1, s_idx_pos % SHOP_CHUNK_SIZE)
        shop_records.append([[st_first, st_last, st_open, st_status, st_mstreak], encoded_cols])

        if ph_items:
            h_idx_pos = len(hist_records)
            hist_chunk_coords[store_id] = (h_idx_pos // HISTORY_CHUNK_SIZE + 1, h_idx_pos % HISTORY_CHUNK_SIZE)
            hist_records.append(ph_items)

    # Pass 3: Build compact frontend_index in exact original store order
    index_shops = []
    searchable_total = 0
    for s in f_shops:
        store_id = int(s[0])
        sid = store_rows[store_id]
        _, prows = raw_stores[sid]
        total_menu = len(s[11])
        sprods = [p for p in s[11] if s[8] and (int(p[4]) & 1)]
        searchable_total += len(sprods)
        sc_id, sc_pos = shop_chunk_coords.get(store_id, (0, 0))
        hc_id, hc_pos = hist_chunk_coords.get(store_id, (0, 0))

        s_head = [
            store_id, s[1], s[2], s[3], s[4], s[5], s[6], s[7], int(s[8]),
            tok_or_neg1(s[9], ts_map), tok_or_neg1(s[10], ts_map),
            total_menu, s[12], short_url_enc(s[13]),
            sc_id, sc_pos, hc_id, hc_pos,
        ]
        if sprods:
            names_col, cats_col, pids_col, flags_col = [], [], [], []
            dpct_col, dsav_col, listed_col, ptype_col = [], [], [], []
            vprice_col, vpct_col = [], []
            for p in sprods:
                old_ord = int(p[0])
                r = prows[old_ord]
                nm = get_p(r, "product_name")
                ct = get_p(r, "category")
                names_col.append(tok_or_neg1(nm, name_map))
                cats_col.append(tok_or_neg1(ct, cat_map))
                pids_col.append(pid_remap[int(p[3])])
                flags_col.append(
                    (int(p[4]) & 15)
                    | ((1 if p[8] else 0) << 4)
                    | ((1 if p[9] else 0) << 5)
                    | ((1 if p[10] else 0) << 6)
                )
                dpct_col.append(num_enc(p[5]))
                dsav_col.append(num_enc(p[6]))
                listed_col.append(tok_or_neg1(p[7], ts_map))
                ptype_col.append(tok_or_neg1(p[11], ptype_map))

                ev = get_p(r, "price_evidence_status")
                mq_eff = get_p(r, "menu_quote_effective_price")
                vd_pct = get_p(r, "verified_discount_pct")
                is_vmenu = (ev == "VERIFIED_MENU")
                vprice_col.append(num_enc(mq_eff) if (is_vmenu and mq_eff is not None and float(mq_eff) > 0) else None)
                vpct_col.append(num_enc(vd_pct) if (p[9] and is_vmenu and vd_pct is not None and float(vd_pct) > 0) else 0)

            p_pack = [
                len(sprods),
                col_encode(names_col), col_encode(cats_col), col_encode(pids_col),
                col_encode(flags_col), col_encode(dpct_col), col_encode(dsav_col),
                col_encode(listed_col), col_encode(ptype_col),
                col_encode(vprice_col), col_encode(vpct_col),
            ]
        else:
            p_pack = [0]
        index_shops.append([s_head, p_pack])

    index_payload = enc.compress(_pack({
        "v": 2,
        "ts": sorted_ts,
        "ptype": sorted_ptype,
        "ev": sorted_ev,
        "pdir": sorted_pdir,
        "avail": sorted_avail,
        "npromo": sorted_npromo,
        "clabel": sorted_clabel,
        "rprices": sorted_rprices,
        "shops": index_shops,
    }))

    dict_entries = {
        "product_name": enc.compress(_pack([1, front_encode_utf8(sorted_names)])),
        "category": enc.compress(_pack([1, front_encode_utf8(sorted_cats)])),
        "__crawl_batches": enc.compress(_pack(d["__crawl_batches"])),
        "__batch_keys": enc.compress(_pack(d["__batch_keys"])),
        "__metadata": enc.compress(_pack(d["__metadata"])),
    }

    shop_chunk_blobs = [
        enc.compress(_pack(shop_records[i:i + SHOP_CHUNK_SIZE]))
        for i in range(0, len(shop_records), SHOP_CHUNK_SIZE)
    ]
    hist_chunk_blobs = [
        enc.compress(_pack(hist_records[i:i + HISTORY_CHUNK_SIZE]))
        for i in range(0, len(hist_records), HISTORY_CHUNK_SIZE)
    ]

    counts = dict(meta_rows["counts"])
    counts["prices"] = len(ordered_old_pids)
    counts["searchable_links"] = searchable_total
    counts["frontend_index_bytes"] = len(index_payload)
    counts["shop_chunks"] = len(shop_chunk_blobs)
    counts["history_chunks"] = len(hist_chunk_blobs)
    meta_rows["counts"] = counts
    meta_rows["inventory_source"] = INVENTORY_SOURCE
    meta_rows["inventory_materialized"] = False

    temp_file = file.with_suffix(file.suffix + ".compacting")
    temp_file.unlink(missing_ok=True)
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

    return {
        "inventory_source": INVENTORY_SOURCE,
        "bytes": file.stat().st_size,
        "product_links": counts["links"],
        "searchable_links": searchable_total,
        "shop_chunks": len(shop_chunk_blobs),
        "history_chunks": len(hist_chunk_blobs),
    }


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

    shop_chunk_counts = {}
    for cid, blob in db.execute("SELECT id, payload FROM shop_chunks"):
        arr = _unpack(dec.decompress(blob))
        shop_chunk_counts[int(cid)] = len(arr)
    hist_chunk_counts = {}
    for cid, blob in db.execute("SELECT id, payload FROM history_chunks"):
        arr = _unpack(dec.decompress(blob))
        hist_chunk_counts[int(cid)] = len(arr)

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
