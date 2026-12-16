"""Small independently addressable lossless state sidecar for incremental stores.

The sidecar is NOT another SQLite; it carries exact normalized FR per-store
records/quotes so 15 workers read only the history of the store they claimed.
"""
from __future__ import annotations
import hashlib
import io
import json
from pathlib import Path
import zstandard as zstd
from compact_direct import CompactStore

FORMAT = "frt-store-state-pack-v1"


def hash_bytes(data):
    return hashlib.sha256(data).hexdigest()


def write_pack(working_db, pack_path, index_path):
    from compact_direct import open_collection
    state=open_collection([working_db])
    try:
        return write_collection_pack(state,pack_path,index_path)
    finally:
        state.close()


def write_collection_pack(state, pack_path, index_path):
    pack_path, index_path = Path(pack_path), Path(index_path)
    if pack_path.exists() or index_path.exists():
        raise FileExistsError("Refusing to overwrite existing incremental state")
    pack_path.parent.mkdir(parents=True, exist_ok=True)
    index_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        index = {}
        with pack_path.open("wb") as packed:
            compressor = zstd.ZstdCompressor(level=9)
            for sid in state.ids():
                shop = state.shop(sid)
                if shop[0]["store_uuid"] != sid:
                    raise ValueError("Cross-store state detected")
                data = json.dumps({"store_uuid": sid, "shop": shop},
                                  ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                frame = compressor.compress(data)
                offset = packed.tell()
                packed.write(frame)
                index[sid] = [offset, len(frame), hash_bytes(data)]
        with index_path.open("wb") as output:
            output.write(zstd.ZstdCompressor(level=12).compress(json.dumps(
                {"format": FORMAT, "stores": index},
                separators=(",", ":")).encode("utf-8")))
        return {"format": FORMAT, "stores": len(index),
                "metadata": state.metadata(), "batches": state.batch_rows(),
                "pack_bytes": pack_path.stat().st_size,
                "index_bytes": index_path.stat().st_size}
    finally:
        pass


def encode_shop(sid,shop,compressor=None):
    data=json.dumps({"store_uuid":sid,"shop":shop},ensure_ascii=False,
                    separators=(",",":")).encode()
    return data,(compressor or zstd.ZstdCompressor(level=9)).compress(data)

def read_index(binary):
    decoded = json.loads(zstd.ZstdDecompressor().decompress(binary))
    if decoded.get("format") != FORMAT or not isinstance(decoded.get("stores"), dict):
        raise ValueError("Invalid incremental store index")
    return decoded["stores"]


def load_shop(sid, index, read_range):
    frame = index.get(sid)
    if frame is None:
        return None
    offset, size, sha = frame
    if offset < 0 or size <= 0:
        raise ValueError("Unsafe store state range")
    compressed = read_range(offset, size)
    try:
        with zstd.ZstdDecompressor().stream_reader(io.BytesIO(compressed)) as reader:
            decoded = reader.read()
    except zstd.ZstdError as error:
        raise ValueError("Incremental store state checksum mismatch: corrupted zstd frame") from error
    if hash_bytes(decoded) != sha:
        raise ValueError("Incremental store state checksum mismatch")
    data = json.loads(decoded)
    if data["store_uuid"] != sid or data["shop"][0]["store_uuid"] != sid:
        raise ValueError("Cross-store incremental state")
    return data["shop"]
