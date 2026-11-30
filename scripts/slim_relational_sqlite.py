"""Compact serving SQLite into compact-web-v2 for browser fzstd + Range reads.

Converts *only the new serving candidate*, not the canonical HF compact state.
Packs searchable store inventories, price histories, and sorted front-coded
string dictionaries while preserving exact counts and browser query semantics.
"""
from __future__ import annotations
import argparse
import contextlib
import json
import sqlite3
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from compact_web_v2 import INVENTORY_SOURCE, pack_serving_sqlite, validate_compact_web_v2


def slim(path, *, defer_final_validation=False):
    file = Path(path)
    before_bytes = file.stat().st_size
    stats = pack_serving_sqlite(file)
    with contextlib.closing(sqlite3.connect(f"file:{file.resolve()}?mode=ro", uri=True)) as db:
        meta = {k: json.loads(v) for k, v in db.execute("SELECT key, value FROM relational_meta")}
        product_count = meta["counts"]["links"]
        if not defer_final_validation:
            if db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                raise ValueError("Slim SQLite integrity mismatch")
            if list(db.execute("PRAGMA foreign_key_check")):
                raise ValueError("Relational links changed in slimming")
            if meta.get("inventory_source") != INVENTORY_SOURCE:
                raise ValueError("Unexpected compacted inventory_source")
            validate_compact_web_v2(db, meta)
        try:
            pages = dict(db.execute("SELECT name, SUM(pgsize) FROM dbstat GROUP BY name"))
        except sqlite3.DatabaseError:
            pages = {}

    after_bytes = file.stat().st_size
    result = {
        "inventory_source": INVENTORY_SOURCE,
        "before_bytes": before_bytes,
        "saved_bytes": before_bytes - after_bytes,
        "bytes": after_bytes,
        "product_links": product_count,
        "searchable_links": stats.get("searchable_links"),
        "shop_chunks": stats.get("shop_chunks"),
        "history_chunks": stats.get("history_chunks"),
        "sqlite_page_breakdown": pages,
    }
    print("FR_SINGLE_DB_COMPACTION=" + json.dumps(result), flush=True)
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--database", required=True)
    p.add_argument("--defer-final-validation", action="store_true", help="The next publication step must fully validate the final DB")
    a = p.parse_args()
    slim(a.database, defer_final_validation=a.defer_final_validation)
