"""Compact serving-only delivery evidence derived from the already verified Feed roster.

No HTTP requests, no changes to the product crawl or price/state semantics.
An observed Feed entry is not proof of delivery to an arbitrary address.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
import uuid
from collections import defaultdict
from pathlib import Path

FORMAT = "delivery-roster-v1"
SOURCE_FIELDS = ("batch_id", "source_run_id", "source_sha", "discovery_sha256", "raw_receipt_sha256")


def _json(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def _source(identity):
    out = {k: str(identity[k]) for k in SOURCE_FIELDS}
    kind = identity.get("evidence_kind")
    if kind is not None:
        if kind != "verified-immutable-raw-feed":
            raise ValueError("Unknown delivery evidence kind")
        out["evidence_kind"] = kind
    if not re.fullmatch(r"[0-9]{14}", out["batch_id"]):
        raise ValueError("Invalid discovery batch")
    if not re.fullmatch(r"[0-9]+", out["source_run_id"]):
        raise ValueError("Invalid discovery run")
    if not re.fullmatch(r"[0-9a-f]{40}", out["source_sha"]):
        raise ValueError("Invalid discovery source SHA")
    for key in ("discovery_sha256", "raw_receipt_sha256"):
        if not re.fullmatch(r"[0-9a-f]{64}", out[key]):
            raise ValueError("Invalid discovery evidence digest")
    return out


def _point_coords(lat, lon):
    if (type(lat) not in (int, float) or type(lon) not in (int, float)
            or not math.isfinite(lat) or not math.isfinite(lon)
            or not -90 <= lat <= 90 or not -180 <= lon <= 180):
        raise ValueError("Invalid observation coordinate")
    return lat, lon


def _uuid(value):
    return str(uuid.UUID(bytes=bytes(value))) if isinstance(value, (bytes, bytearray, memoryview)) else str(uuid.UUID(str(value)))


def project_verified_discovery(shared, discovered, identity):
    """Call only after load_shared_discovery and queue/Raw provenance verification."""
    source = _source(identity)
    if str(shared["run_id"]) != source["source_run_id"] or shared["source_sha"] != source["source_sha"]:
        raise ValueError("Discovery source differs from Raw receipt")
    coverage = shared["discovery_coverage"]
    plan, reports = coverage["plan"], coverage["reports"]
    if not plan or [p["id"] for p in plan] != [r["point_id"] for r in reports]:
        raise ValueError("Missing/invalid discovery report")
    coords = {}
    members = defaultdict(set)
    for p, report in zip(plan, reports):
        pid = p["id"]
        if pid in coords or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", pid):
            raise ValueError("Duplicate or invalid discovery point")
        if type(report["pages"]) is not int or report["pages"] < 1 or type(report["stores"]) is not int or report["stores"] < 0:
            raise ValueError("Invalid point coverage report")
        coords[pid] = _point_coords(p["latitude"], p["longitude"])
    if sum(r["pages"] for r in reports) != shared["feed_pages"]:
        raise ValueError("Discovery page count mismatch")
    for sid, store in discovered.items():
        canonical = _uuid(sid)
        if canonical != sid or _uuid(store["store_uuid"]) != canonical:
            raise ValueError("Noncanonical store ID")
        observations = store.get("discovered_points")
        if not observations:
            raise ValueError("Discovered store lacks observations")
        for observation in observations:
            pid = observation["point_id"]
            if coords.get(pid) != _point_coords(observation["lat"], observation["lon"]):
                raise ValueError("Observation does not belong to verified point")
            members[pid].add(canonical)
    points = []
    for report in reports:
        pid = report["point_id"]
        stores = sorted(members[pid])
        if len(stores) != report["stores"]:
            raise ValueError("Observation count does not match verified Feed report")
        points.append([pid, *coords[pid], stores])
    roster = {"format": FORMAT, "source": source, "points": points}
    return {**roster, "sha256": hashlib.sha256(_json(roster)).hexdigest()}


def validate_roster(roster, identity):
    if roster.get("format") != FORMAT or roster.get("source") != _source(identity):
        raise ValueError("Wrong delivery roster batch or source")
    payload = {k: v for k, v in roster.items() if k != "sha256"}
    if hashlib.sha256(_json(payload)).hexdigest() != roster.get("sha256"):
        raise ValueError("Delivery roster checksum mismatch")
    ids = set()
    for pid, lat, lon, stores in roster["points"]:
        _point_coords(lat, lon)
        if pid in ids or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", pid):
            raise ValueError("Duplicate delivery point")
        ids.add(pid)
        if stores != sorted(set(stores)) or any(_uuid(s) != s for s in stores):
            raise ValueError("Invalid point roster")
    if not ids:
        raise ValueError("Missing delivery observations")


def write_roster(path, roster):
    import zstandard as zstd
    validate_roster(roster, roster["source"])
    path = Path(path)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_bytes(zstd.ZstdCompressor(level=10).compress(_json(roster)))
    temp.replace(path)


def read_roster(path, identity):
    import zstandard as zstd
    roster = json.loads(zstd.ZstdDecompressor().decompress(Path(path).read_bytes()))
    validate_roster(roster, identity)
    return roster


def build_delivery_index(roster, identity, uuid_to_store_id):
    """Map UUIDs to this exact serving batch's integer IDs; no old ID reuse."""
    validate_roster(roster, identity)
    mapping = {_uuid(k): v for k, v in uuid_to_store_id.items()}
    if any(type(v) is not int or v <= 0 for v in mapping.values()) or len(set(mapping.values())) != len(mapping):
        raise ValueError("Invalid serving store ID mapping")
    missing = set()
    points = []
    for pid, lat, lon, stores in roster["points"]:
        missing.update(s for s in stores if s not in mapping)
        points.append([pid, lat, lon, sorted(mapping[s] for s in stores if s in mapping)])
    return {"format": "delivery-index-v1", "source": roster["source"],
            "roster_sha256": roster["sha256"], "points": points,
            "unmapped_store_count": len(missing)}


def distance_km(a, b, c, d):
    p, q = math.radians(a), math.radians(c)
    h = math.sin((q-p)/2)**2 + math.cos(p)*math.cos(q)*math.sin(math.radians(d-b)/2)**2
    return 12742 * math.asin(math.sqrt(min(1, max(0, h))))


def resolve_scope(stores, delivery_index, lat, lon, radius_km):
    """Reference implementation: same existing search radius for nearby probes.

    stores maps ID to (latitude, longitude, active). The union does not apply a
    second distance cap to stores observed at nearby probes. No new user setting.
    """
    _point_coords(lat, lon)
    if type(radius_km) not in (int, float) or not math.isfinite(radius_km) or not 0.1 <= radius_km <= 5:
        raise ValueError("Search radius must retain existing 0.1–5 km bounds")
    geographic = set()
    eligible = {sid for sid, (_, _, active) in stores.items() if active}
    for sid in eligible:
        a, b, _ = stores[sid]
        if a is None or b is None:
            continue
        try:
            _point_coords(a, b)
        except ValueError:
            continue
        if distance_km(lat, lon, a, b) <= radius_km:
            geographic.add(sid)
    observed = {sid for _, a, b, ids in delivery_index["points"]
                if distance_km(lat, lon, a, b) <= radius_km for sid in ids} & eligible
    return geographic, observed - geographic
