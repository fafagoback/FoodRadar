"""Read-only recovery of same-batch FRT delivery evidence from immutable HF Raw.

The original discovery artifact is preferred by the candidate driver. If it has
expired, verify every archived Feed response, the original captured points, accepted
pagination, total pages, and exact raw task UUID roster. Do not contact UE.
"""
from collections import defaultdict
import hashlib
import json
import re
import uuid
from pathlib import PurePosixPath

import zstandard as zstd
from discovery_evidence import PAGE_NAME
from discovery_coverage import validate_points, merge_store_points
from feed_core import extract_stores_from_feed
from menu_core import canonical_store_uuid
from fr_db.delivery_projection import project_verified_discovery


def sha(data):
    return hashlib.sha256(data).hexdigest()


def recover(manifest, index, points, reader, identity):
    points = validate_points(points)
    batch = identity["batch_id"]
    if (manifest["batch_id"] != batch or index["batch_id"] != batch
            or manifest["format"] != "foodradar-immutable-http-body-v2"
            or index["format"] != "foodradar-raw-frames-index-v2"
            or not (manifest.get("complete") or manifest.get("partial_replayable"))):
        raise ValueError("Wrong/unverified Raw batch")
    checks = manifest["responses"]
    members = index["non_db_responses"]
    # Check exact feed membership against the immutable manifest before range reads.
    names = {name for name in checks if name.startswith("feed/")}
    if not names or names != {name for name in members if name.startswith("feed/")}:
        raise ValueError("Raw Feed index membership mismatch")
    grouped = defaultdict(lambda: defaultdict(list))
    frames = defaultdict(list)
    dirs = {}
    for name in sorted(names):
        parts = PurePosixPath(name).parts
        if len(parts) != 4 or not re.fullmatch(r"shard-\d{2}",parts[1]):
            raise ValueError("Unexpected Feed archive member")
        pid=parts[2]
        if dirs.setdefault(pid,parts[1]) != parts[1]:
            raise ValueError("One point belongs to multiple shards")
        match=PAGE_NAME.fullmatch(parts[3])
        if match is None:
            raise ValueError("Invalid Feed page name")
        page,attempt,status=map(int,match.groups())
        offset,size,start,length,checksum=members[name]
        if checksum!=checks[name] or min(offset,start)<0 or min(size,length)<=0:
            raise ValueError("Invalid Feed archive entry")
        frames[(offset,size)].append((name,start,length,checksum))
        grouped[pid][page].append((attempt,status,name))
    if set(grouped)!={p["id"] for p in points}:
        raise ValueError("Raw does not contain every original exploration point")
    # One fetch per frame, hash every member including unsuccessful attempts.
    bodies={}
    for (offset,size), entries in sorted(frames.items()):
        payload=zstd.ZstdDecompressor().decompress(reader(offset,size))
        for name,start,length,checksum in entries:
            body=payload[start:start+length]
            if len(body)!=length or sha(body)!=checksum:
                raise ValueError("Original Feed checksum mismatch: "+name)
            # Only retain accepted-status bodies; all other original bytes checked.
            if name.endswith("-status-200.body"):
                bodies[name]=body
    discovered={}
    reports=[]
    for point in points:
        pid=point["id"]
        pages=grouped[pid]
        if set(pages)!=set(range(1,len(pages)+1)):
            raise ValueError("Raw Feed page gap")
        found={}
        offset=0
        for page in range(1,len(pages)+1):
            accepted=False
            for _,status,name in sorted(pages[page]):
                if status!=200:
                    continue
                try:
                    data=json.loads(bodies.pop(name)).get("data")
                    if not isinstance(data,dict) or "feedItems" not in data:
                        continue
                    meta=data.get("meta")
                    if not isinstance(meta,dict) or not isinstance(meta.get("hasMore"),bool):
                        continue
                    items=data["feedItems"]
                    extracted=extract_stores_from_feed(items)
                except (ValueError,TypeError,KeyError,AttributeError,OverflowError):
                    continue
                for item in extracted:
                    key=item["store_uuid"] or item["store_url"]
                    if not key:
                        continue
                    if key not in found:
                        found[key]={**item,"discovered_points":[{"point_id":pid,"lat":point["latitude"],
                             "lon":point["longitude"],"county":point.get("county","台灣")}]}
                    else:
                        for field in ("name","store_lat","store_lon","rating_score","rating_count","image_url"):
                            if item.get(field) and not found[key].get(field):
                                found[key][field]=item[field]
                new_offset=meta.get("offset",offset)
                if meta["hasMore"] and (new_offset==offset or not items):
                    continue
                if meta["hasMore"]!=(page<len(pages)):
                    raise ValueError("Raw Feed terminal page mismatch")
                offset=new_offset
                accepted=True
                break
            if not accepted:
                raise ValueError("No accepted Raw Feed page: "+pid+"/"+str(page))
        for item in found.values():
            sid=str(uuid.UUID(canonical_store_uuid(item["store_uuid"],item["store_url"])))
            if sid not in discovered:
                discovered[sid]={**item,"store_uuid":sid}
            else:
                merge_store_points(discovered[sid],item)
        reports.append({"point_id":pid,"pages":len(pages),"stores":len(found)})
    if sum(r["pages"] for r in reports)!=manifest["feed_pages"]:
        raise ValueError("Original Feed total page count differs")
    expected={str(uuid.UUID(s["store_uuid"])) for s in manifest["stores"]}
    from discovery_evidence import scheduled_ids
    if set(scheduled_ids(sorted(discovered), manifest.get("crawl_scope"))) != expected:
        raise ValueError("Recovered Feed roster differs from immutable Raw store roster")
    proof={"batch_id":batch,"archive_sha256":manifest["archive_sha256"],
           "plan":points,"reports":reports,"checks":{k:checks[k] for k in sorted(names)}}
    identity={**identity,"evidence_kind":"verified-immutable-raw-feed",
              "discovery_sha256":sha(json.dumps(proof,sort_keys=True,ensure_ascii=False,separators=(",",":")).encode())}
    shared={"run_id":identity["source_run_id"],"source_sha":identity["source_sha"],
            "feed_pages":manifest["feed_pages"],"discovery_coverage":{"plan":points,"reports":reports}}
    return project_verified_discovery(shared,discovered,identity)
