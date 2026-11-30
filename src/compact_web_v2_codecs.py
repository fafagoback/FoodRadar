"""Binary, numeric, string front-coding, and columnar codecs for compact-web-v2."""
from __future__ import annotations

from collections import Counter
import uuid

import msgpack

URL_PREFIX = "https://www.ubereats.com/tw/store/"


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
