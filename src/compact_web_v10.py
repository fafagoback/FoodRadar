"""Experimental, offline FRT V10 serving encoder.

Eight existing SQL tables; no changes to canonical State or Raw. The publisher
intentionally does not accept this candidate until reader and parity gates pass.
"""
from __future__ import annotations

import hashlib
import math
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import zstandard as zstd
from compact_web_v2 import (
    HISTORY_CHUNK_SIZE, UUID_CHUNK_SIZE, _build_token_pools, _pack_v3_records,
    _encode_store_url, _write_compacted_sqlite,
)
from compact_web_v2_codecs import (
    _pack, _unpack, col_encode, col_decode, num_enc, num_dec,
    adaptive_cjk_encode, front_encode_bytes, pack_uuids_122, leb128_encode, leb128_decode,
)
from fr_db.delivery_projection import build_delivery_index

FORMAT = "foodradar-relational-overlay-v10"
GROUPS = ("deal", "promo", "new", "normal")
DICT_SEGMENT = 2048
MAX_ROWS = 16384
TARGET_BYTES = 256 * 1024
HEADER_STORES = 128
PRODUCT_COLUMNS = ("store_id", "ordinal", "name", "category", "price_id",
                   "flags", "discount", "saving", "listed", "first_seen",
                   "platform_discount", "discount_started_at", "deal_card")


def observed_time(value):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).strip().replace(" ", "T").replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone(timedelta(hours=8)))
        return dt.timestamp()
    except (ValueError, TypeError, OverflowError):
        return None


def geographic_key(s):
    """Morton locality; original coordinate precision is retained in the index."""
    lat, lon = s[4], s[5]
    if lat is None or lon is None:
        return (1, 0, int(s[0]))
    a, b = float(lat), float(lon)
    if not math.isfinite(a) or not math.isfinite(b):
        return (1, 0, int(s[0]))
    y, x = int((a+90)*10000), int((b+180)*10000)
    z = 0
    for i in range(22):
        z |= ((x >> i) & 1) << (2*i)
        z |= ((y >> i) & 1) << (2*i+1)
    return (0, z, int(s[0]))


def is_new_dish(store_first, product_first, latest):
    a, b, end = map(observed_time, (store_first, product_first, latest))
    return (a is not None and b is not None and end is not None
            and a <= end-7*86400 < b <= end)


def group_for(flags, promo, new):
    if flags & 2:
        return "deal"
    if promo:
        return "promo"
    if new:
        return "new"
    return "normal"


def discount_start_at(variants, observations, current, latest_at):
    """Port the pinned V9 discountStartAt/historyEvents contract.

    Compare chronological effective unit prices from verified history masks,
    never infer a start date when the preceding higher price is unobserved.
    """
    if not latest_at or current is None or not current > 0:
        return None
    prices = {}
    for fields, mask in variants:
        menu, _, _, _, received, _, payable = fields
        if not (menu > 0 and received > 0 and payable > 0):
            continue
        bits = int.from_bytes(mask, "little")
        while bits:
            bit = bits & -bits
            pos = bit.bit_length()-1
            if pos >= len(observations):
                raise ValueError("History mask references missing observation")
            at = str(observations[pos][1])
            if at and at <= latest_at:
                prices[at] = payable/(100*received)
            bits ^= bit
    if latest_at in prices and abs(prices[latest_at]-current) >= 0.005:
        return None
    prices[latest_at] = current
    ordered = sorted(prices)
    i = len(ordered)-1
    while i and abs(prices[ordered[i-1]]-current) < 0.005:
        i -= 1
    return ordered[i] if i and prices[ordered[i-1]] > current else None


def _float(value):
    return float(value or 0)


def _deal_card(src, s, r, p):
    # A limited projection for deal rows only. Store/name/category/price use
    # canonical IDs. Order URL is omitted when it equals the store URL.
    get = lambda key: src.get_p(r, key)
    raw = _float(get("menu_quote_price") or get("price"))
    verified = _float(get("menu_quote_effective_price"))
    effective = verified if verified > 0 else raw
    return [get("product_uuid"), num_enc(_float(get("seven_day_reference_price"))),
            num_enc(effective), num_enc(raw),
            get("order_url") if get("order_url") != s[13] else None,
            get("last_seen"), get("menu_quote_quantity") or get("quantity") or 1]


def _packed(enc, value):
    return enc.compress(_pack(value))


def _columnar(rows):
    return [10, len(rows), [col_encode(list(c), allow_split_ex=True) for c in zip(*rows)]]


def decode_product_block(value):
    version, n, columns = value
    if version != 10 or not 0 < n <= MAX_ROWS or len(columns) != len(PRODUCT_COLUMNS):
        raise ValueError("Invalid V10 product block")
    return list(zip(*(col_decode(c, n) for c in columns)))


class BlockWriter:
    def __init__(self, encoder):
        self.encoder = encoder
        self.payloads = {}
        self.directory = []
        self.buffers = {k: [] for k in GROUPS}
        self.counters = defaultdict(int)

    def _flush(self, group, rows):
        if not rows:
            return
        blob = _packed(self.encoder, _columnar(rows))
        if len(blob) > TARGET_BYTES and len(rows) > 1:
            mid = len(rows)//2
            self._flush(group, rows[:mid])
            self._flush(group, rows[mid:])
            return
        key = f"products:{group}:{self.counters[group]:06d}"
        self.counters[group] += 1
        ids = sorted({r[0] for r in rows})
        mask = 0
        for r in rows:
            mask |= (1 if r[5]&2 else 0) | (2 if r[5]&64 else 0) | (4 if r[5]&16 else 0)
        self.directory.append([key, ids, mask, len(rows), len(blob), hashlib.sha256(blob).hexdigest()])
        self.payloads[key] = blob

    def add(self, group, row):
        buf = self.buffers[group]
        buf.append(row)
        if len(buf) >= MAX_ROWS:
            self._flush(group, buf)
            buf.clear()

    def finish(self):
        for group, buf in self.buffers.items():
            self._flush(group, buf)
            buf.clear()


def build_frontend_blocks(src, pools, active_entries, shop_coords, history_coords, encoder,
                          delivery_roster, delivery_identity):
    latest = max(str(row[1]) for row in src.dicts["__crawl_batches"] if row[1])
    latest_time = observed_time(latest)
    if latest_time is None:
        raise ValueError("Missing verified source date")
    if delivery_identity["batch_id"] != src.meta_rows["batch"]:
        raise ValueError("Delivery source and serving batch differ")
    observations = src.dicts["__batch_keys"]
    ordered = {int(s[0]): rows for _, _, _, s, rows in active_entries}
    writer = BlockWriter(encoder)
    geos, headers, header_directory = [], [], []
    tok = pools.tok_or_neg1
    sorted_shops = sorted(src.f_shops, key=geographic_key)
    total = 0

    def flush_headers():
        if not headers:
            return
        key = f"store_headers:{len(header_directory):06d}"
        writer.payloads[key] = _packed(encoder, headers)
        header_directory.append([key, sorted(h[0] for h in headers)])
        headers.clear()

    for s in sorted_shops:
        sid = int(s[0])
        raw_id = src.store_rows[sid]
        _, prows = src.raw_stores[raw_id]
        products = ordered.get(sid, [])
        store_first = observed_time(s[9])
        new_store = bool(s[8] and store_first is not None and latest_time-7*86400 < store_first <= latest_time)
        # products/current/ref/promos/newStores/newProducts/deals/maxSavings
        summary = [0,0,0,0,int(new_store),0,0,0.0]
        ph = src.raw_ph[raw_id] if products else {}
        for ordinal, p in enumerate(products):
            old = int(p[0])
            r = prows[old]
            get = lambda k: src.get_p(r, k)
            first = get("first_seen")
            new = is_new_dish(s[9], first, latest)
            native = get("price_evidence_status") == "VERIFIED_MENU"
            verified = native and _float(get("menu_quote_effective_price")) > 0
            f = ((int(p[4]) & 15) | (int(new)<<4) | (int(bool(p[9]))<<5)
                 | (int(bool(p[10]))<<6) | (int(verified)<<7))
            vpct = _float(get("verified_discount_pct")) if p[9] and native else 0
            deal = bool(f&2)
            card = _deal_card(src,s,r,p) if deal else None
            date = (discount_start_at(ph.get(old, []), observations,
                         num_dec(card[2]), str(get("last_seen") or latest)) if deal else None)
            row = [sid, ordinal, tok(get("product_name"), pools.name_map),
                   tok(get("category"), pools.cat_map), pools.pid_remap[int(p[3])],
                   f, num_enc(p[5]), num_enc(p[6]), tok(p[7], pools.ts_map),
                   tok(first, pools.ts_map), num_enc(vpct), date, card]
            writer.add(group_for(f, p[10], new), row)
            summary[0] += 1
            summary[1] += bool(f&8)
            summary[2] += _float(p[5]) > 0
            summary[3] += bool(p[10])
            summary[5] += new
            summary[6] += deal
            summary[7] = max(summary[7], _float(p[6]))
        total += len(products)
        geos.append([sid, s[4], s[5], int(bool(s[8])), *summary, s[6]])
        headers.append([sid, tok(s[9], pools.ts_map), tok(s[10], pools.ts_map),
                        len(s[11]), s[12], _encode_store_url(s[13], s[1], raw_id),
                        *shop_coords.get(sid,(0,0)), *history_coords.get(sid,(0,0)),
                        len(products)])
        if len(headers) >= HEADER_STORES:
            flush_headers()
    flush_headers()
    writer.finish()
    writer.payloads["geo_stores"] = _packed(encoder, geos)
    writer.payloads["geo_manifest"] = _packed(encoder, {"products": writer.directory,
                                                        "headers": header_directory})
    delivery = build_delivery_index(delivery_roster, delivery_identity,
                                     {u: sid for sid,u in src.store_rows.items()})
    # Keep the full 1,558-point directory compact, and download only the
    # geographically relevant membership blocks (never the whole island).
    points = sorted(delivery["points"], key=lambda p: geographic_key([0,None,None,None,p[1],p[2]]))
    directory = []
    for start in range(0,len(points),16):
        key = f"delivery:{start//16:06d}"
        rows = []
        for pid, lat, lon, ids in points[start:start+16]:
            delta = [ids[0]] + [b-a for a,b in zip(ids,ids[1:])] if ids else []
            rows.append([pid,len(ids),leb128_encode(delta)])
            directory.append([pid,lat,lon,key])
        writer.payloads[key] = _packed(encoder, rows)
    writer.payloads["delivery_points"] = _packed(encoder,{
        "source":delivery["source"],"roster_sha256":delivery["roster_sha256"],
        "unmapped_store_count":delivery["unmapped_store_count"],"points":directory})
    return writer.payloads, total


def _dictionary(encoder, pools, c1, c2, shared_descs, source):
    result = {"__cjk": _packed(encoder, [c1,c2]),
              "__tokens": _packed(encoder, {k: getattr(pools, "sorted_"+k) for k in
                             ("ts","ptype","ev","pdir","avail","npromo","clabel")}),
              "shared_descs": _packed(encoder, front_encode_bytes(
                    [adaptive_cjk_encode(s,c1,c2) for s in shared_descs]))}
    for key, strings in (("product_name", pools.sorted_names), ("category", pools.sorted_cats)):
        for start in range(0,len(strings),DICT_SEGMENT):
            result[f"{key}:{start//DICT_SEGMENT:06d}"] = _packed(encoder, front_encode_bytes(
                [adaptive_cjk_encode(s,c1,c2) for s in strings[start:start+DICT_SEGMENT]]))
    for key in ("__crawl_batches","__batch_keys","__metadata"):
        result[key] = _packed(encoder, source.dicts[key])
    return result


def build_candidate(file, source, encoder, store_rows, *, delivery_roster, delivery_identity):
    file = Path(file)
    if file.exists():
        raise FileExistsError("Candidate may not overwrite existing SQLite")
    if delivery_roster is None or delivery_identity is None:
        raise ValueError("V10 requires verified same-batch delivery evidence")
    pools = _build_token_pools(source)
    chunks, history, sc, hc, shared_uuids, descs, c1, c2, active = _pack_v3_records(
        source, pools, store_sort_key=geographic_key)
    indexes, searchable = build_frontend_blocks(source, pools, active, sc, hc, encoder,
                                                  delivery_roster, delivery_identity)
    dictionaries = _dictionary(encoder, pools, c1, c2, descs, source)
    uuids = [_packed(encoder, pack_uuids_122(shared_uuids[i:i+UUID_CHUNK_SIZE]))
             for i in range(0,len(shared_uuids),UUID_CHUNK_SIZE)]
    shops = [_packed(encoder, c) for c in chunks]
    histories = [_packed(encoder, history[i:i+HISTORY_CHUNK_SIZE])
                 for i in range(0,len(history),HISTORY_CHUNK_SIZE)]
    meta = dict(source.meta_rows)
    counts = dict(meta["counts"])
    counts.update(prices=len(pools.pid_remap),searchable_links=searchable,
                  frontend_index_bytes=sum(map(len,indexes.values())),
                  uuid_chunks=len(uuids),shop_chunks=len(shops),history_chunks=len(histories))
    meta.update(format=FORMAT,inventory_source="compact-web-v10-candidate",
                inventory_materialized=False,counts=counts,
                dictionary_segment=DICT_SEGMENT,product_columns=list(PRODUCT_COLUMNS),
                delivery_source=delivery_roster["source"])
    _write_compacted_sqlite(file,source.price_rows,pools.pid_remap,indexes,dictionaries,
                            uuids,shops,histories,meta,store_full_rows=store_rows)
    with sqlite3.connect(file) as db:
        report = validate_candidate(db, meta)
    return {**report,"bytes":file.stat().st_size,"format":FORMAT,
            "frontend_index_bytes":counts["frontend_index_bytes"],
            "dictionary_bytes":sum(map(len,dictionaries.values())),
            "product_links":counts["links"],"searchable_links":searchable}


def validate_candidate(db, meta):
    """Structural/inventory checks; semantic parity must additionally use V9 oracle."""
    if meta["format"] != FORMAT or db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
        raise ValueError("Invalid V10 SQLite")
    dec = zstd.ZstdDecompressor()
    read = lambda blob: _unpack(dec.decompress(blob))
    def index(key):
        r = db.execute("SELECT payload FROM relational_frontend_index WHERE key=?",(key,)).fetchone()
        if r is None:
            raise ValueError("Missing V10 index: "+key)
        return r[0]
    geos = read(index("geo_stores"))
    manifest = read(index("geo_manifest"))
    delivery = read(index("delivery_points"))
    store_ids = {r[0] for r in db.execute("SELECT id FROM relational_stores")}
    prices = {r[0] for r in db.execute("SELECT id FROM relational_prices")}
    if len(geos) != len(store_ids) or {r[0] for r in geos} != store_ids:
        raise ValueError("Geo store inventory mismatch")
    if delivery["source"] != meta["delivery_source"] or delivery["source"]["batch_id"] != meta["batch"]:
        raise ValueError("Delivery provenance mismatch")
    point_ids = set()
    delivery_blocks = defaultdict(set)
    for pid, lat, lon, key in delivery["points"]:
        if pid in point_ids or not math.isfinite(lat) or not math.isfinite(lon):
            raise ValueError("Invalid delivery point directory")
        point_ids.add(pid)
        delivery_blocks[key].add(pid)
    for key, expected_points in delivery_blocks.items():
        rows = read(index(key))
        if {r[0] for r in rows}!=expected_points or len(rows)!=len(expected_points):
            raise ValueError("Delivery block directory mismatch")
        for pid,count,delta in rows:
            last=0
            for d in leb128_decode(delta,count):
                last+=d
                if d<=0 or last not in store_ids:
                    raise ValueError("Invalid delivery store reference")
    # Avoid a set of fourteen million Python tuples: bitsets per store ordinal.
    expected = {r[0]:r[4] for r in geos}
    seen = {sid:bytearray((n+7)//8) for sid,n in expected.items() if n}
    counted = defaultdict(int)
    keys = {"geo_stores","geo_manifest","delivery_points",*delivery_blocks}
    for key, ids, mask, size, length, digest in manifest["products"]:
        if key in keys:
            raise ValueError("Duplicate product block key")
        keys.add(key)
        payload = index(key)
        if len(payload) != length or hashlib.sha256(payload).hexdigest() != digest:
            raise ValueError("Product block checksum mismatch")
        rows = decode_product_block(read(payload))
        if len(rows)!=size or sorted({r[0] for r in rows})!=ids:
            raise ValueError("Product block directory mismatch")
        group = key.split(":")[1]
        actual_mask = 0
        for r in rows:
            sid, ordinal, nm, cat, pid, flags = r[:6]
            if (sid not in seen or not 0<=ordinal<expected[sid] or pid not in prices
                    or not flags&1 or group_for(flags,flags&64,flags&16)!=group):
                raise ValueError("Invalid product link")
            if bool(r[-1]) != bool(flags&2):
                raise ValueError("Unexpected deal projection")
            bit = 1 << (ordinal&7)
            if seen[sid][ordinal>>3]&bit:
                raise ValueError("Duplicated product ordinal")
            seen[sid][ordinal>>3] |= bit
            counted[sid] += 1
            actual_mask |= (1 if flags&2 else 0)|(2 if flags&64 else 0)|(4 if flags&16 else 0)
        if actual_mask != mask:
            raise ValueError("Product block mask mismatch")
    header_ids = set()
    links = 0
    for key, ids in manifest["headers"]:
        if key in keys:
            raise ValueError("Duplicate header block")
        keys.add(key)
        rows = read(index(key))
        if sorted(r[0] for r in rows)!=ids or header_ids.intersection(ids):
            raise ValueError("Store header directory mismatch")
        header_ids.update(ids)
        for row in rows:
            if expected[row[0]]!=row[-1]:
                raise ValueError("Store header searchable inventory differs")
            links += row[3]
    if header_ids != store_ids or links!=meta["counts"]["links"]:
        raise ValueError("Store header inventory mismatch")
    if any(counted[sid]!=n for sid,n in expected.items()):
        raise ValueError("Missing product ordinal")
    if keys != {r[0] for r in db.execute("SELECT key FROM relational_frontend_index")}:
        raise ValueError("Unindexed frontend block")
    if sum(counted.values())!=meta["counts"]["searchable_links"]:
        raise ValueError("Searchable inventory count mismatch")
    return {"stores":len(store_ids),"searchable_links":sum(counted.values()),
            "product_blocks":len(manifest["products"]),"unmapped_delivery_stores":delivery["unmapped_store_count"]}
