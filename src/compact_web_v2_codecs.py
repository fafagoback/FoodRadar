"""Binary, numeric, string front-coding, adaptive CJK, and columnar codecs for compact-web-v2."""
from __future__ import annotations

from collections import Counter
import math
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


def compact_num_enc(value):
    """Encode num_enc output using 1-byte fixint dollars when exact multiple of 100 cents."""
    if value is None:
        return None
    if isinstance(value, list):
        return [value[0]]
    if value >= 0 and value % 100 == 0:
        return value // 100
    return -value if value > 0 else [value / 100.0]


def compact_num_dec(value):
    """Decode compact_num_enc output back to num_enc representation (cents int or [float])."""
    if value is None:
        return None
    if isinstance(value, list):
        return num_enc(value[0])
    if value >= 0:
        return value * 100
    return -value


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


def leb128_encode(values: list[int]) -> bytes:
    buf = bytearray()
    for v in values:
        if v < 0:
            raise ValueError(f"leb128_encode requires non-negative ints, got {v}")
        while v >= 0x80:
            buf.append((v & 0x7F) | 0x80)
            v >>= 7
        buf.append(v)
    return bytes(buf)


def leb128_decode(buf: bytes, count: int) -> list[int]:
    out: list[int] = []
    i = 0
    length = len(buf)
    for _ in range(count):
        v = 0
        shift = 0
        while True:
            if i >= length:
                raise ValueError("Truncated LEB128 stream")
            b = buf[i]
            i += 1
            v |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7
        out.append(v)
    if i != length:
        raise ValueError("Trailing bytes in LEB128 stream")
    return out


def zigzag_leb128_encode(values: list[int]) -> bytes:
    buf = bytearray()
    for v in values:
        z = (v << 1) if v >= 0 else ((-v) << 1) - 1
        while z >= 0x80:
            buf.append((z & 0x7F) | 0x80)
            z >>= 7
        buf.append(z)
    return bytes(buf)


def zigzag_leb128_decode(buf: bytes, count: int) -> list[int]:
    out: list[int] = []
    i = 0
    length = len(buf)
    for _ in range(count):
        z = 0
        shift = 0
        while True:
            if i >= length:
                raise ValueError("Truncated ZigZag LEB128 stream")
            b = buf[i]
            i += 1
            z |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7
        out.append((z >> 1) ^ -(z & 1))
    if i != length:
        raise ValueError("Trailing bytes in ZigZag LEB128 stream")
    return out


def pack_uuids_122(uuid_list: list) -> list:
    """Pack 16-byte RFC4122 v4/v5 UUIDs into 122 random bits + 1-byte version tag; fallback for others."""
    bitbuf = 0
    bitlen = 0
    packed_bits = bytearray()
    tags = bytearray()
    exceptions = []
    for item in uuid_list:
        if isinstance(item, (bytes, bytearray, memoryview)) and len(item) == 16:
            b = bytes(item)
            ver = b[6] >> 4
            if (b[8] & 0xC0) == 0x80 and ver in (4, 5):
                tags.append(ver - 4)
                v128 = int.from_bytes(b, "big")
                val122 = ((v128 >> 80) << 74) | (((v128 >> 64) & 0x0FFF) << 62) | (v128 & ((1 << 62) - 1))
                bitbuf = (bitbuf << 122) | val122
                bitlen += 122
                while bitlen >= 8:
                    bitlen -= 8
                    packed_bits.append((bitbuf >> bitlen) & 0xFF)
                    bitbuf &= (1 << bitlen) - 1
                continue
        tags.append(2)
        exceptions.append(bytes(item) if isinstance(item, (bytearray, memoryview)) else item)
    if bitlen > 0:
        packed_bits.append((bitbuf << (8 - bitlen)) & 0xFF)
    return [len(uuid_list), bytes(tags), bytes(packed_bits), exceptions]


def unpack_uuids_122(pack: list) -> list:
    """Unpack 122-bit packed UUID list back to exact 16-byte UUIDs or fallback strings."""
    n, tags, pbits, exceptions = pack
    out = []
    bitbuf = 0
    bitlen = 0
    byte_idx = 0
    ex_idx = 0
    mask122 = (1 << 122) - 1
    mask62 = (1 << 62) - 1
    for i in range(n):
        t = tags[i]
        if t == 2:
            out.append(exceptions[ex_idx])
            ex_idx += 1
        else:
            while bitlen < 122:
                bitbuf = (bitbuf << 8) | pbits[byte_idx]
                byte_idx += 1
                bitlen += 8
            shift = bitlen - 122
            val122 = (bitbuf >> shift) & mask122
            bitlen = shift
            bitbuf &= (1 << bitlen) - 1
            v128 = (
                ((val122 >> 74) << 80)
                | ((4 + t) << 76)
                | (((val122 >> 62) & 0x0FFF) << 64)
                | (0b10 << 62)
                | (val122 & mask62)
            )
            out.append(v128.to_bytes(16, "big"))
    return out


def adaptive_cjk_build_table(strings: list[str]) -> tuple[str, str]:
    """Build compact 1-byte/2-byte CJK lookup tables for all CJK Unified Ideographs in strings."""
    freq = Counter(ch for s in strings for ch in s if "\u4e00" <= ch <= "\u9fff")
    n = len(freq)
    if n <= 126:
        c1_chars = "".join(ch for ch, _ in freq.most_common(n))
        return c1_chars, ""
    pages = math.ceil((n - 126) / 255)
    c1_count = 126 - pages
    c1_list = [ch for ch, _ in freq.most_common(c1_count)]
    c1_set = set(c1_list)
    c2_list = sorted(ch for ch in freq if ch not in c1_set)
    return "".join(c1_list), "".join(c2_list)


def adaptive_cjk_encode(s: str, c1_chars: str, c2_chars: str) -> bytes:
    pages = (len(c2_chars) + 255) // 256
    c1_base = 0x80 + pages
    c1_map = {ch: c1_base + i for i, ch in enumerate(c1_chars)}
    c2_map = {ch: (0x80 + (i >> 8), i & 0xFF) for i, ch in enumerate(c2_chars)}
    out = bytearray()
    for ch in s:
        cp = ord(ch)
        if cp < 0x80:
            out.append(cp)
        elif ch in c1_map:
            out.append(c1_map[ch])
        elif ch in c2_map:
            b1, b2 = c2_map[ch]
            out.append(b1)
            out.append(b2)
        elif cp <= 0xFFFF:
            out.append(0xFE)
            out.append(cp >> 8)
            out.append(cp & 0xFF)
        else:
            out.append(0xFF)
            out.append((cp >> 16) & 0xFF)
            out.append((cp >> 8) & 0xFF)
            out.append(cp & 0xFF)
    return bytes(out)


def adaptive_cjk_decode(blob: bytes, c1_chars: str, c2_chars: str) -> str:
    pages = (len(c2_chars) + 255) // 256
    c1_base = 0x80 + pages
    chars: list[str] = []
    i = 0
    length = len(blob)
    while i < length:
        b = blob[i]
        if b < 0x80:
            chars.append(chr(b))
            i += 1
        elif b < c1_base:
            idx = ((b - 0x80) << 8) | blob[i + 1]
            chars.append(c2_chars[idx])
            i += 2
        elif b < 0xFE:
            chars.append(c1_chars[b - c1_base])
            i += 1
        elif b == 0xFE:
            chars.append(chr((blob[i + 1] << 8) | blob[i + 2]))
            i += 3
        else:
            chars.append(chr((blob[i + 1] << 16) | (blob[i + 2] << 8) | blob[i + 3]))
            i += 4
    return "".join(chars)


def front_encode_bytes(blobs: list[bytes]) -> list:
    prefixes = bytearray()
    big_prefixes = []
    lengths = []
    chunks = []
    prev = b""
    for cur in blobs:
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
    return [bytes(prefixes), big_prefixes, leb128_encode(lengths), b"".join(chunks)]


def front_decode_bytes(encoded: list) -> list[bytes]:
    prefixes, big_prefixes, len_bytes, suffix_bytes = encoded
    count = len(prefixes)
    lengths = leb128_decode(len_bytes, count)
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
        out.append(cur)
        prev = cur
    if offset != len(suffix_bytes) or big_idx != len(big_prefixes):
        raise ValueError("Corrupted front-coded byte dictionary")
    return out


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


def col_encode(values: list, *, allow_split_ex: bool = False) -> list:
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
        if allow_split_ex:
            ex_idx = []
            ex_val = []
            prev = 0
            for i, v in enumerate(values):
                if _pack(v) != top_wire:
                    ex_idx.append(i - prev)
                    prev = i
                    ex_val.append(v)
            options.append([6, [default_val, leb128_encode(ex_idx), ex_val]])
        else:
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
    if kind == 6:
        default_val, ex_idx_bytes, ex_val = payload
        out = [default_val] * count
        deltas = leb128_decode(bytes(ex_idx_bytes), len(ex_val))
        idx = 0
        for d, val in zip(deltas, ex_val):
            idx += d
            out[idx] = val
        return out
    raise ValueError(f"Unknown column encoding kind: {kind}")


def opt_cw_enc(cw: dict, key: str, transform=None):
    if key not in cw:
        return -1
    val = cw[key]
    if val is None:
        return -2
    return transform(val) if transform else val
