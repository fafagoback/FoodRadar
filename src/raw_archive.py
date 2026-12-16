"""ZSTD-15 framed immutable Raw archive & index (no TAR overhead, zero-recompression concat)."""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import tarfile
import threading

import zstandard as zstd

from raw_io import digest_file, safe_name

FRAMED_RAW_FORMAT = "foodradar-immutable-http-body-v2"
FRAMED_INDEX_FORMAT = "foodradar-raw-frames-index-v2"
DEFAULT_ZSTD_LEVEL = 15
DEFAULT_MAX_FRAME_RAW_BYTES = 8 * 1024 * 1024
DEFAULT_NON_DB_FRAME_RAW_BYTES = 4 * 1024 * 1024


def _compressor(level: int = DEFAULT_ZSTD_LEVEL) -> zstd.ZstdCompressor:
    return zstd.ZstdCompressor(level=level, write_checksum=True, write_content_size=True)


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class FramedRawWriter:
    """Write ZSTD-15 framed Raw payload and per-response byte-range index."""

    def __init__(self, frames_path: Path, index_path: Path | None = None, *, level: int = DEFAULT_ZSTD_LEVEL):
        self.frames_path = Path(frames_path)
        self.index_path = Path(index_path) if index_path is not None else None
        self.frames_path.parent.mkdir(parents=True, exist_ok=True)
        if self.index_path is not None:
            self.index_path.parent.mkdir(parents=True, exist_ok=True)
        self.level = int(level)
        self._local = threading.local()
        self._lock = threading.RLock()
        self._fp = self.frames_path.open("wb")
        self.checks: dict[str, str] = {}
        self.raw_bytes = 0
        self.stores: dict[str, dict[str, list]] = {}
        self.non_db_responses: dict[str, list] = {}
        self._non_db_buf: list[tuple[str, bytes, str]] = []
        self._non_db_buf_bytes = 0
        self._closed = False

    def _write_frame(self, items: list[tuple[str, bytes, str]], target_map: dict[str, list]) -> None:
        if not items:
            return
        raw_buf = bytearray()
        spans = []
        names = set()
        for name, body, expected in items:
            safe_name(name)
            if not name.endswith(".body") or name in names:
                raise ValueError("Duplicate or invalid Raw body: " + name)
            actual = _sha256(body)
            if actual != expected:
                raise ValueError("Raw body SHA256 mismatch: " + name)
            names.add(name)
            spans.append((name, len(raw_buf), len(body), actual))
            raw_buf.extend(body)
        if not hasattr(self._local, "compressor"):
            self._local.compressor = _compressor(self.level)
        compressed = self._local.compressor.compress(bytes(raw_buf))
        # Independent stores compress concurrently; only the append is serialized.
        with self._lock:
            if self._closed or names.intersection(self.checks):
                raise ValueError("Duplicate Raw body or closed writer")
            frame_offset = self._fp.tell()
            self._fp.write(compressed)
            for name, inner_offset, inner_size, actual in spans:
                self.checks[name] = actual
                self.raw_bytes += inner_size
                target_map[name] = [frame_offset, len(compressed), inner_offset, inner_size, actual]

    def add_store_group(self, store_uuid: str, members: list[tuple[str, bytes, str]]) -> None:
        """Compress one store's responses into 1 ZSTD-15 frame (splitting only >8 MiB)."""
        with self._lock:
            if store_uuid in self.stores:
                raise ValueError("Duplicate Raw store: " + store_uuid)
            store_map = self.stores.setdefault(store_uuid, {})
        if not members:
            return
        batch: list[tuple[str, bytes, str]] = []
        batch_bytes = 0
        for name, body, expected in members:
            if batch and batch_bytes + len(body) > DEFAULT_MAX_FRAME_RAW_BYTES:
                self._write_frame(batch, store_map)
                batch = []
                batch_bytes = 0
            batch.append((name, body, expected))
            batch_bytes += len(body)
        if batch:
            self._write_frame(batch, store_map)

    def add_non_db(self, name: str, body: bytes, expected: str) -> None:
        """Buffer feed/failed responses into bounded ZSTD-15 frames."""
        if self._non_db_buf and self._non_db_buf_bytes + len(body) > DEFAULT_NON_DB_FRAME_RAW_BYTES:
            self._write_frame(self._non_db_buf, self.non_db_responses)
            self._non_db_buf = []
            self._non_db_buf_bytes = 0
        self._non_db_buf.append((name, body, expected))
        self._non_db_buf_bytes += len(body)

    def append_verified_worker_frames(self, worker_frames_path, worker_index, expected_checks, *, selected_stores=None):
        """Append a contiguous, fully verified stream once; accept file or path."""
        by_frame = {}
        indexed_names = set()
        stores = worker_index.get("stores") or {}
        non_db=worker_index.get("non_db_responses") or {}
        selected=set(stores) if selected_stores is None else set(selected_stores)
        if not selected.issubset(stores) or (selected_stores is not None and non_db):
            raise ValueError("Invalid selected worker store roster")
        groups=list(stores.items())+([(None,non_db)] if non_db else [])
        for sid, resp_map in groups:
            if sid is not None and sid in selected and sid in self.stores:
                raise ValueError("Duplicate Raw store across workers: " + sid)
            if sid is not None and sid in selected:
                self.stores[sid] = {}
            for name, entry in resp_map.items():
                safe_name(name)
                if (sid is None or sid in selected) and name in self.checks or name in indexed_names:
                    raise ValueError("Duplicate Raw body across workers: " + name)
                foff, fsize, ioff, isize, sha = entry
                if foff < 0 or fsize <= 0 or ioff < 0 or isize < 0 or expected_checks.get(name) != sha:
                    raise ValueError("Worker index range or SHA256 mismatch: " + name)
                indexed_names.add(name)
                by_frame.setdefault((foff, fsize), []).append((sid, name, ioff, isize, sha))
        if indexed_names != set(expected_checks):
            raise ValueError("Worker frame member inventory mismatch")
        dec = zstd.ZstdDecompressor()
        from contextlib import nullcontext
        source = nullcontext(worker_frames_path) if hasattr(worker_frames_path, "read") else Path(worker_frames_path).open("rb")
        cursor = 0
        with source as src:
            for (foff, fsize), entries in sorted(by_frame.items()):
                if foff != cursor:
                    raise ValueError("Noncontiguous worker frame stream")
                comp = src.read(fsize)
                if len(comp) != fsize:
                    raise ValueError("Truncated worker ZSTD-15 frame")
                wanted={sid is None or sid in selected for sid, *_ in entries}
                if len(wanted)!=1:
                    raise ValueError("One frame crosses accepted and unaccepted stores")
                keep=wanted.pop()
                raw = dec.decompress(comp)
                frame_offset=self._fp.tell()
                inner_cursor = 0
                for sid, name, ioff, isize, sha in sorted(entries, key=lambda e: (e[2], e[3])):
                    if ioff != inner_cursor:
                        raise ValueError("Unindexed or overlapping Raw frame bytes")
                    body = raw[ioff:ioff + isize]
                    if len(body) != isize or _sha256(body) != sha:
                        raise ValueError("Worker frame body SHA256 mismatch: " + name)
                    if keep:
                        self.checks[name] = sha
                        self.raw_bytes += isize
                        target=self.non_db_responses if sid is None else self.stores[sid]
                        target[name] = [frame_offset, fsize, ioff, isize, sha]
                    inner_cursor += isize
                if inner_cursor != len(raw):
                    raise ValueError("Unindexed Raw frame tail")
                if keep:
                    self._fp.write(comp)
                cursor += fsize
            if src.read(1):
                raise ValueError("Unindexed compressed frame tail")

    def finalize(self, *, batch_id: str = "") -> dict:
        if self._closed:
            raise ValueError("Writer already closed")
        if self.index_path is not None and (len(batch_id) != 14 or not batch_id.isdecimal()):
            raise ValueError("Framed Raw index requires a 14-digit batch ID")
        if self._non_db_buf:
            self._write_frame(self._non_db_buf, self.non_db_responses)
            self._non_db_buf = []
            self._non_db_buf_bytes = 0
        self._fp.close()
        self._closed = True
        index_obj = {
            "format": FRAMED_INDEX_FORMAT,
            "batch_id": batch_id,
            "stores": self.stores,
            "non_db_responses": self.non_db_responses,
        }
        index_sha256 = None
        if self.index_path is not None:
            payload = json.dumps(index_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            self.index_path.write_bytes(zstd.ZstdCompressor(level=12, write_content_size=True).compress(payload))
            index_sha256 = digest_file(self.index_path)
        return {
            "frames_sha256": digest_file(self.frames_path),
            "index_sha256": index_sha256,
            "frames_bytes": self.frames_path.stat().st_size,
            "raw_bytes": self.raw_bytes,
            "index": index_obj,
        }

    def __enter__(self):
        return self

    def __exit__(self, kind, value, tb):
        if not self._closed:
            self._fp.close()
            self._closed = True
        if kind is not None:
            self.frames_path.unlink(missing_ok=True)
            if self.index_path is not None:
                self.index_path.unlink(missing_ok=True)


class FramedRawReader:
    """TarFile-compatible reader over local capture.frames.zst + capture.index.json.zst."""

    def __init__(self, frames_path: Path, index_path: Path):
        self.frames_path = Path(frames_path)
        self.index_path = Path(index_path)
        raw_idx = zstd.ZstdDecompressor().decompress(self.index_path.read_bytes())
        self.index = json.loads(raw_idx)
        if self.index.get("format") != FRAMED_INDEX_FORMAT:
            raise ValueError("Unsupported framed Raw index format")
        self.entries: dict[str, list] = {}
        for resp_map in (self.index.get("stores") or {}).values():
            self.entries.update(resp_map)
        self.entries.update(self.index.get("non_db_responses") or {})
        self._fp = self.frames_path.open("rb")
        self._dec = zstd.ZstdDecompressor()
        self._last_frame_key: tuple[int, int] | None = None
        self._last_frame_raw: bytes = b""

    def getmembers(self):
        members = []
        for name, entry in self.entries.items():
            info = tarfile.TarInfo(name)
            info.size = entry[3]
            members.append(info)
        return members

    def extractfile(self, member):
        name = member.name if hasattr(member, "name") else str(member)
        foff, fsize, ioff, isize, sha = self.entries[name]
        key = (foff, fsize)
        if self._last_frame_key != key:
            self._fp.seek(foff)
            comp = self._fp.read(fsize)
            if len(comp) != fsize:
                raise ValueError("Truncated Raw frame: " + name)
            self._last_frame_raw = self._dec.decompress(comp)
            self._last_frame_key = key
        body = self._last_frame_raw[ioff:ioff + isize]
        if len(body) != isize or _sha256(body) != sha:
            raise ValueError("Framed Raw body checksum mismatch: " + name)
        return io.BytesIO(body)

    def extract_all(self, dest_dir: Path) -> int:
        dest_dir = Path(dest_dir)
        count = 0
        for name in sorted(self.entries):
            out = dest_dir / safe_name(name)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_bytes(self.extractfile(name).read())
            count += 1
        return count

    def close(self):
        self._fp.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


@contextmanager
def open_raw_archive(frames_or_tar_path: Path, index_path: Path | None = None):
    """Open either v2 ZSTD-15 framed Raw or legacy v1 capture.tar.gz."""
    p = Path(frames_or_tar_path)
    if index_path is not None or p.name.endswith(".frames.zst"):
        idx = Path(index_path) if index_path is not None else p.with_name("capture.index.json.zst")
        with FramedRawReader(p, idx) as reader:
            yield reader
    else:
        from raw_io import seekable_archive
        with seekable_archive(p) as reader:
            yield reader
