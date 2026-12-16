"""Persist Feed HTTP evidence, not a second production task roster.

Supabase owns the store task roster and priority. Store request metadata is
reconstructed from the unchanged original HTTP bodies; no Uber calls are made.
Legacy manifests remain readable for old Raw recovery and offline fixtures.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import uuid
from pathlib import Path
from contextlib import ExitStack
from datetime import datetime, timezone
import shutil

from discovery_coverage import merge_store_points, validate_points
from feed_core import extract_stores_from_feed
from menu_core import canonical_store_uuid

ROSTER_SOURCE = "sb"
PRIVATE_FIELDS = {"stores", "workload_weights", "section_workload_weights"}
PAGE_NAME = re.compile(r"page-(\d{4,})-attempt-(\d{2,})-status-(\d+)\.body")


def compact_bytes(manifest):
    if manifest.get("roster_source") != ROSTER_SOURCE:
        raise ValueError("Not an SB discovery evidence manifest")
    return json.dumps({k: v for k, v in manifest.items() if k not in PRIVATE_FIELDS},
                      ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def manifest_digest(path, manifest=None):
    raw = path.read_bytes()
    doc = json.loads(raw) if manifest is None else manifest
    return hashlib.sha256(compact_bytes(doc) if doc.get("roster_source") == ROSTER_SOURCE
                          else raw).hexdigest()


class FeedEvidence:
    """Read original Feed bytes from legacy files or independent lossless shard packs."""
    def __init__(self, root):
        self.root=Path(root)
        self.stack=ExitStack()
        self.sources={}
        self.packs=[]
    def __enter__(self):
        from raw_archive import FramedRawReader
        try:
            for path in sorted(self.root.rglob("*.body")):
                self.sources[path.relative_to(self.root).as_posix()]=path
            pack_dir=self.root/"feed-packs"
            for frames in sorted(pack_dir.glob("shard-*.frames.zst")):
                shard=frames.name.removesuffix(".frames.zst")
                index=frames.with_name(shard+".index.json.zst")
                reader=self.stack.enter_context(FramedRawReader(frames,index))
                if reader.index["stores"] or not reader.entries:
                    raise ValueError("Invalid Feed pack")
                for name in reader.entries:
                    if not name.startswith("feed/"+shard+"/") or name in self.sources:
                        raise ValueError("Duplicate or misplaced Feed pack body")
                    self.sources[name]=reader
                self.packs.append((frames,reader.index))
            expected={p.name for p,_ in self.packs}
            expected|={name.removesuffix(".frames.zst")+".index.json.zst" for name in expected}
            if pack_dir.exists() and {p.name for p in pack_dir.iterdir()}!=expected:
                raise ValueError("Unexpected Feed pack files")
            return self
        except BaseException:
            self.stack.close()
            raise
    def __exit__(self,*exc):
        self.stack.close()
    def read(self,name):
        source=self.sources[name]
        return source.read_bytes() if isinstance(source,Path) else source.extractfile(name).read()
    def validate(self,checks):
        if set(checks)!=set(self.sources):
            raise ValueError("Feed HTTP evidence file mismatch")
        for name,expected in checks.items():
            if hashlib.sha256(self.read(name)).hexdigest()!=expected:
                raise ValueError("Feed HTTP evidence checksum mismatch: "+name)

def pack_feed(root,shard):
    """Compress a discovery shard before transfer; never modify HTTP body bytes."""
    from raw_archive import FramedRawWriter
    root=Path(root)
    directory=root/"feed"/shard
    bodies=sorted(directory.rglob("*.body"))
    if not bodies:
        raise ValueError("Missing Feed bodies for "+shard)
    pack=root/"feed-packs"
    pack.mkdir(exist_ok=True)
    with FramedRawWriter(pack/(shard+".frames.zst"),pack/(shard+".index.json.zst")) as writer:
        for path in bodies:
            body=path.read_bytes()
            writer.add_non_db(path.relative_to(root).as_posix(),body,hashlib.sha256(body).hexdigest())
        writer.finalize(batch_id=datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))
    shutil.rmtree(directory)

def reconstruct_stores(manifest, raw_root):
    """Read the actual accepted Feed pages in the same order as discovery."""
    with FeedEvidence(raw_root) as evidence:
        return _reconstruct_stores(manifest, raw_root, evidence)

def _reconstruct_stores(manifest, raw_root, evidence):
    coverage = manifest["discovery_coverage"]
    points = validate_points(coverage["plan"])
    reports = coverage["reports"]
    if [p["id"] for p in points] != [r["point_id"] for r in reports]:
        raise ValueError("Feed evidence point mismatch")
    checks = manifest["raw_checksums"]
    if not isinstance(checks, dict) or not checks:
        raise ValueError("Missing original Feed HTTP evidence")
    evidence.validate(checks)
    directories = {}
    point_files = {}
    for rel in checks:
        parts = Path(rel).parts
        if len(parts) != 4 or parts[0] != "feed" or not re.fullmatch(r"shard-\d{2}", parts[1]):
            raise ValueError("Invalid Feed evidence path")
        pid = parts[2]
        directory = raw_root / parts[0] / parts[1] / pid
        if pid in directories and directories[pid] != directory:
            raise ValueError("Feed point belongs to multiple shards")
        directories[pid] = directory
        point_files.setdefault(pid,[]).append(rel)
    if set(directories) != {p["id"] for p in points}:
        raise ValueError("Feed evidence directories differ from coverage")
    all_stores = {}
    # FRT merges shards in index order and each shard in plan order.
    # Reconstruct in that identical order to retain metadata and delivery point precedence.
    ordered = sorted(zip(points, reports), key=lambda pair: directories[pair[0]["id"]].parent.name)
    for point, report in ordered:
        pid = point["id"]
        directory = directories[pid]
        by_page = {}
        for file in point_files[pid]:
            match = PAGE_NAME.fullmatch(Path(file).name)
            if match is None:
                raise ValueError("Unexpected Feed HTTP evidence filename")
            page, attempt, status = map(int, match.groups())
            by_page.setdefault(page, []).append((attempt, status, file))
        if set(by_page) != set(range(1, report["pages"] + 1)):
            raise ValueError("Feed HTTP evidence page gap")
        found = {}
        offset = 0
        for page in range(1, report["pages"] + 1):
            accepted = False
            for _, status, file in sorted(by_page[page]):
                if status != 200:
                    continue
                try:
                    data = json.loads(evidence.read(file)).get("data")
                    if not isinstance(data, dict) or "feedItems" not in data:
                        continue
                    meta = data.get("meta")
                    if not isinstance(meta, dict) or not isinstance(meta.get("hasMore"), bool):
                        continue
                    items = data["feedItems"]
                    extracted = extract_stores_from_feed(items)
                except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
                    continue
                # Match live scan_single_point, including metadata enrichment
                # from earlier successful HTTP attempts whose pagination stalled.
                for store in extracted:
                    key = store["store_uuid"] or store["store_url"]
                    if not key:
                        continue
                    if key not in found:
                        found[key] = {**store, "discovered_points": [{
                            "point_id": pid, "lat": point["latitude"],
                            "lon": point["longitude"], "county": point.get("county", "台灣")} ]}
                    else:
                        for field in ("name", "store_lat", "store_lon", "rating_score", "rating_count", "image_url"):
                            if store.get(field) and not found[key].get(field):
                                found[key][field] = store[field]
                next_offset = meta.get("offset", offset)
                if meta["hasMore"] and (next_offset == offset or len(items) == 0):
                    continue
                if meta["hasMore"] != (page < report["pages"]):
                    raise ValueError("Feed HTTP evidence pagination mismatch")
                offset = next_offset
                accepted = True
                break
            if not accepted:
                raise ValueError("No accepted Feed HTTP response for page " + str(page))
        if len(found) != report["stores"]:
            raise ValueError("Feed HTTP evidence store count mismatch")
        for item in found.values():
            sid = str(uuid.UUID(canonical_store_uuid(item["store_uuid"], item["store_url"])))
            if sid not in all_stores:
                all_stores[sid] = {**item, "store_uuid": sid}
            else:
                merge_store_points(all_stores[sid], item)
    if not all_stores:
        raise ValueError("Empty reconstructed Feed evidence")
    return [all_stores[sid] for sid in sorted(all_stores)]


def read_manifest(path):
    p = Path(path)
    if p.name.endswith(".zst"):
        import zstandard as zstd
        return json.loads(zstd.ZstdDecompressor().decompress(p.read_bytes()))
    doc = json.loads(p.read_bytes())
    if doc.get("roster_source") == ROSTER_SOURCE and "stores" not in doc:
        if PRIVATE_FIELDS & doc.keys():
            raise ValueError("Duplicate task data in published Feed evidence")
        doc["stores"] = reconstruct_stores(doc, p.parent / "raw")
    return doc


def scheduled_ids(ids, schedule):
    if not schedule:
        return ids
    excluded = set(schedule["excluded"])
    if len(ids) != schedule["discovered"] or not excluded.issubset(ids) or len(excluded) != len(schedule["excluded"]):
        raise ValueError("Schedule differs from verified Feed")
    return [sid for sid in ids if sid not in excluded]


def write_worker_roster(discovery_path, output_path, *, epoch=""):
    """Write minimal per-store request roster (no Feed HTTP bodies) for the 15 crawl workers."""
    import zstandard as zstd
    src = Path(discovery_path)
    doc = json.loads(src.read_bytes())
    stores = doc.get("stores")
    if not stores:
        stores = reconstruct_stores(doc, src.parent / "raw")
    # Preserve the exact request context and fallback metadata; only omit Feed bodies.
    minimal = stores
    if doc.get("crawl_scope"):
        selected = set(scheduled_ids([s["store_uuid"] for s in stores], doc["crawl_scope"]))
        minimal = [s for s in stores if s["store_uuid"] in selected]
    roster = {
        "format": "foodradar-worker-roster-v1",
        "run_id": doc["run_id"],
        "source_sha": doc["source_sha"],
        "run_attempt": doc.get("run_attempt", int(os.environ.get("FR_POOL_ATTEMPT", "1"))),
        "epoch": epoch or manifest_digest(src, doc)[:16],
        "assignment_mode": "dynamic",
        "owner_count": 15,
        "ownership": None,
        "feed_pages": doc["feed_pages"],
        "stores": minimal,
    }
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(roster, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    out.write_bytes(zstd.ZstdCompressor(level=12, write_content_size=True).compress(payload))
    return out


def compact_for_upload(path):
    doc = json.loads(path.read_bytes())
    if doc.get("roster_source") != ROSTER_SOURCE:
        raise ValueError("Refusing to upload a legacy duplicate task roster")
    # Verify full metadata parity before deleting the transient local seed.
    if reconstruct_stores(doc, path.parent / "raw") != doc["stores"]:
        raise ValueError("Feed evidence reconstruction differs from seeded stores")
    data = compact_bytes(doc)
    if hashlib.sha256(data).hexdigest() != manifest_digest(path, doc):
        raise ValueError("Feed evidence identity changed")
    temp = path.with_suffix(".tmp")
    temp.write_bytes(data)
    os.replace(temp, path)
    return hashlib.sha256(data).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("--roster-output", type=Path, default=None)
    parser.add_argument("--epoch", default="")
    parser.add_argument("--pack-feed", action="store_true")
    args = parser.parse_args()
    if args.roster_output is not None:
        write_worker_roster(args.path, args.roster_output, epoch=args.epoch)
    print("FR_FEED_EVIDENCE_SHA256=" + compact_for_upload(args.path))
    if args.pack_feed:
        raw=args.path.parent/"raw"
        for shard in sorted((raw/"feed").glob("shard-*")):
            if shard.is_dir():
                pack_feed(raw,shard.name)
