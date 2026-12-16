"""Recurring, fail-closed canonical checkpoint storage optimizer.

Use exact decoded MessagePack identity, real random-access latency and file
bytes. Do NOT add another product corpus, new DB schema or immutable HF Raw.
This algorithm is a physical optimization, not part of the HF format contract.
"""
from __future__ import annotations
import json
import os
import sqlite3
import tempfile
from pathlib import Path
import msgpack
import zstandard as zstd
from compact_repack import build,benchmark,digest
from compact_payload import PayloadCodec,KEY as PAYLOAD_KEY
from compact_templates import Templates

METRICS=("open_ms","scan_ms","state_p95_us","history_p95_us","pair_p95_us")
MIN_SAVING_FRACTION=0.02
MAX_LATENCY_RATIO=1.15

def is_better(original_bytes,candidate_bytes,baseline,measured):
    """Accept a materially smaller exact candidate without a major slowdown."""
    if original_bytes<=0 or candidate_bytes>=original_bytes*(1-MIN_SAVING_FRACTION):
        return False
    if any(not baseline.get(k) or k not in measured or
           measured[k]>baseline[k]*MAX_LATENCY_RATIO for k in METRICS):
        return False
    return True

def optimize_part(part, *,measure=benchmark):
    path=Path(part.path)
    part.conn.commit()
    before_bytes=path.stat().st_size
    before_digest=digest(path)
    base=measure(path,repeats=3)
    with tempfile.TemporaryDirectory(prefix="fr-auto-compact-",dir=path.parent) as folder:
        candidate=Path(folder)/"candidate.db"
        info=build(path,candidate,1024,levels=(12,16),share=False)
        candidate_digest=digest(candidate)
        if candidate_digest!=before_digest:
            raise ValueError("Canonical checkpoint compaction changed decoded records")
        after_bytes=candidate.stat().st_size
        tested=measure(candidate,repeats=3)
        accepted=is_better(before_bytes,after_bytes,base,tested)
        if accepted:
            part.conn.close()
            os.replace(candidate,path)
            part.conn=sqlite3.connect(path)
            part.conn.execute("PRAGMA journal_mode=MEMORY")
            part.conn.execute("PRAGMA temp_store=MEMORY")
            part.d={k:msgpack.unpackb(zstd.ZstdDecompressor().decompress(v),
                    raw=False,strict_map_key=False)
                    for k,v in part.conn.execute("SELECT key,payload FROM dictionary")}
            part.templates=Templates(part.d)
            part.payload_codec=PayloadCodec(part.d.get(PAYLOAD_KEY))
            part.tokens.clear()
            if digest(path)!=before_digest:
                raise ValueError("Installed canonical checkpoint differs from original")
            if part.conn.execute("PRAGMA integrity_check").fetchone()[0]!="ok":
                raise ValueError("Compacted checkpoint failed SQLite integrity check")
        # save_direct(..., optimize=True) uses this explicit marker to avoid
        # re-running the older expensive and statistically noisier experiment.
        marker=path.with_suffix(path.suffix+".physical.json")
        marker.write_text(json.dumps({"version":3,"bytes":path.stat().st_size}))
    result={"accepted":accepted,"before_bytes":before_bytes,
        "after_bytes":path.stat().st_size,"saved_bytes":before_bytes-path.stat().st_size,
        "exact_digest":before_digest,"page_size":1024,"shared_template_pool":False,
        "original_latency":base,"candidate_latency":tested,**info}
    print("FOODRADAR_RECURRING_STORAGE_CHOICE="+json.dumps(result),flush=True)
    return result

def optimize_collection(state):
    state.flush()
    return [optimize_part(part) for part in state.parts]
