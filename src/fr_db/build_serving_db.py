"""Build the production FRT SQLite using the shared FR Gemini encoder."""
import argparse
import hashlib
import json
import sys
from pathlib import Path

import zstandard as zstd

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "scripts")]

from build_relational_db import load_checkpoint
from compact_direct import open_collection
from compact_web_v2 import _compact_from_source
from compact_web_adapter import load_serving_source


def build_serving_db(collection, output, *, serving_format='v9', delivery_roster=None, delivery_identity=None):
    output = Path(output)
    if output.exists():
        raise FileExistsError(f"Refusing to overwrite {output}")
    source, store_rows = load_serving_source(collection)
    encoder = zstd.ZstdCompressor(level=22, write_content_size=True)
    if serving_format == "v10":
        from compact_web_v10 import build_candidate
        return build_candidate(output, source, encoder, store_rows,
                               delivery_roster=delivery_roster, delivery_identity=delivery_identity)
    if serving_format != "v9":
        raise ValueError("Unsupported serving format")
    return _compact_from_source(output, source, encoder, store_full_rows=store_rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sources = parser.add_mutually_exclusive_group(required=True)
    sources.add_argument("--checkpoint", type=Path)
    sources.add_argument("--working-db", type=Path, help="Verified single CompactStore SQLite from DB 16")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--serving-format", choices=("v9","v10"), default="v9")
    parser.add_argument("--delivery-roster", type=Path)
    parser.add_argument("--delivery-identity", type=Path, help="Verified independent source identity JSON")
    args = parser.parse_args()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    if args.working_db:
        if not args.working_db.is_file():
            raise FileNotFoundError(args.working_db)
        state = open_collection([args.working_db])
    else:
        state, _ = load_checkpoint(args.checkpoint)
    try:
        roster = identity = None
        if args.serving_format == "v10":
            if args.delivery_roster is None or args.delivery_identity is None:
                parser.error("V10 candidate requires verified delivery roster and independent identity")
            from delivery_projection import read_roster
            identity = json.loads(args.delivery_identity.read_text(encoding="utf-8"))
            roster = read_roster(args.delivery_roster, identity)
        report = build_serving_db(state, args.output, serving_format=args.serving_format,
                                  delivery_roster=roster, delivery_identity=identity)
    finally:
        state.close()
    with args.output.open("rb") as file:
        report["sha256"] = hashlib.file_digest(file, "sha256").hexdigest()
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print("FR_SINGLE_DB_COMPACTION=" + json.dumps(report, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
