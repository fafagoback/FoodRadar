"""Build compact-web-v2 serving SQLite directly from a verified compact checkpoint."""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "src"))

from build_relational_db import load_checkpoint
from compact_direct import open_collection
from compact_web_v2 import INVENTORY_SOURCE, build_direct_compact_web_v2, validate_compact_web_v2


def _open_checkpoint_collection(checkpoint: str | Path):
    path = Path(checkpoint)
    if path.is_dir():
        state, _ = load_checkpoint(path)
        return state
    if path.is_file():
        return open_collection([path])
    raise FileNotFoundError(f"Checkpoint not found: {path}")


def build_web_db(
    checkpoint: str | Path,
    output: str | Path,
    *,
    report: str | Path | None = None,
    defer_final_validation: bool = False,
    zstd_level: int = 22,
) -> dict:
    """Build and optionally validate compact-web-v2 SQLite directly from checkpoint."""
    out = Path(output)
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.exists():
        out.unlink()

    state = _open_checkpoint_collection(checkpoint)
    try:
        data = build_direct_compact_web_v2(state, out, zstd_level=zstd_level)
    finally:
        state.close()

    with contextlib.closing(sqlite3.connect(f"file:{out.resolve()}?mode=ro", uri=True)) as db:
        if not defer_final_validation:
            if db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                raise ValueError("Direct compact SQLite integrity mismatch")
            if list(db.execute("PRAGMA foreign_key_check")):
                raise ValueError("Direct compact SQLite foreign_key_check failed")
            meta = {k: json.loads(v) for k, v in db.execute("SELECT key, value FROM relational_meta")}
            if meta.get("inventory_source") != INVENTORY_SOURCE:
                raise ValueError("Unexpected compacted inventory_source")
            validate_compact_web_v2(db, meta)
        try:
            pages = dict(db.execute("SELECT name, SUM(pgsize) FROM dbstat GROUP BY name"))
        except sqlite3.DatabaseError:
            pages = {}

    digest = hashlib.sha256()
    with out.open("rb") as fp:
        for part in iter(lambda: fp.read(1024 * 1024), b""):
            digest.update(part)
    data["sha256"] = digest.hexdigest()
    data["sqlite_page_breakdown"] = pages

    if report:
        report_path = Path(report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")

    print("FR_SINGLE_DB_COMPACTION=" + json.dumps(data, ensure_ascii=False), flush=True)
    return data


def main() -> None:
    p = argparse.ArgumentParser(description="Build compact-web-v2 serving SQLite directly from compact state checkpoint")
    p.add_argument("--checkpoint", default="data/state-checkpoint")
    p.add_argument("--output", required=True)
    p.add_argument("--report")
    p.add_argument("--zstd-level", type=int, default=22)
    p.add_argument(
        "--defer-final-validation",
        action="store_true",
        help="Skip duplicate validation here when publish validates the final DB immediately afterward",
    )
    args = p.parse_args()
    build_web_db(
        args.checkpoint,
        args.output,
        report=args.report,
        defer_final_validation=args.defer_final_validation,
        zstd_level=args.zstd_level,
    )


if __name__ == "__main__":
    main()
