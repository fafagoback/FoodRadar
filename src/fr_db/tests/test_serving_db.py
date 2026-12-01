"""Compare the FRT serving output with the pinned Gemini encoder."""
import contextlib
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
import uuid
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "scripts"), str(ROOT / "src/fr_db")]

from build_serving_db import build_serving_db
from compact_checkpoint import create, _pack, _unpack
from compact_direct import open_collection
from compact_web_v2 import build_direct_compact_web_v2
from publish_relational_overlay_v9 import validate
from serving_state import ensure_schema_and_migrations


class TestServingDB(unittest.TestCase):
    def test_global_tokens_and_history_masks_match_single_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source.db"
            batch = "20261130092537"
            now = "2026-11-30T09:25:37+08:00"
            prev = "2026-11-25T09:25:37+08:00"
            ids = [str(uuid.UUID(int=i)) for i in (1, 2)]
            with contextlib.closing(sqlite3.connect(source)) as db:
                ensure_schema_and_migrations(db)
                db.execute("INSERT INTO metadata VALUES('latest_batch',?)", (batch,))
                db.execute("INSERT INTO crawl_batches VALUES(?,?,?,?,0,0)", (batch, now, 2, 2))
                for i, sid in enumerate(ids):
                    pid = str(uuid.UUID(int=10+i))
                    price = 100+50*i
                    db.execute("""INSERT INTO stores(store_uuid,name,first_seen,last_seen,status,state_hash,is_open)
                                  VALUES(?,?,?,?,?,?,1)""", (sid, f"店{i}", prev, now, "active", "h"))
                    db.execute("""INSERT INTO products(store_uuid,product_uuid,product_name,category,description,
                                  price,quantity,promo_type,effective_price,first_seen,last_seen,status,state_hash,
                                  is_open,delivery_available,price_evidence_status,listing_started_at)
                                  VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,1,1,'VERIFIED_MENU',?)""",
                               (sid,pid,f"商品{i}","主食","共用描述",price,1,"無",price,prev,now,"active","h",prev))
                    observed_batch = batch if i else "20261125092537"
                    db.execute("""INSERT INTO product_price_observations
                                  (batch_id,store_uuid,product_uuid,observed_at,menu_price_cents,promotion_type,
                                   buy_quantity,free_quantity,received_quantity,original_total_cents,payable_total_cents,source_hash)
                                  VALUES(?,?,?,?,?,'NONE',1,0,1,?,?,'h')""",
                               (observed_batch,sid,pid,now if i else prev,price*100,price*100,price*100))
                db.commit()
            single = root / "single.db"
            parts = [root / f"part-{i}.db" for i in range(2)]
            create(source, single)
            for sid, part in zip(ids, parts):
                create(source, part, store_ids=[sid])
            # Checkpoints are allowed to assign different local bit positions.
            with contextlib.closing(sqlite3.connect(parts[1])) as db:
                key = db.execute("SELECT payload FROM dictionary WHERE key='__batch_keys'").fetchone()[0]
                db.execute("UPDATE dictionary SET payload=? WHERE key='__batch_keys'", (_pack(list(reversed(_unpack(key)))),))
                for sid, payload in db.execute("SELECT store,payload FROM price_history").fetchall():
                    rows = _unpack(payload)
                    for _, variants in rows:
                        for variant in variants:
                            n = int.from_bytes(variant[1], "little")
                            variant[1] = bytes([((n & 1) << 1) | ((n & 2) >> 1)])
                    db.execute("UPDATE price_history SET payload=? WHERE store=?", (_pack(rows), sid))
                db.commit()
            baseline, result = root / "baseline.db", root / "result.db"
            state = open_collection([single])
            try:
                build_direct_compact_web_v2(state, baseline)
            finally:
                state.close()
            state = open_collection(parts)
            try:
                build_serving_db(state, result)
            finally:
                state.close()
            validate(result)
            # DB 16 produces a single working CompactStore SQLite; 03 packs it.
            direct, report = root / "direct.db", root / "direct.json"
            from build_serving_db import main as builder_main
            with patch("sys.argv", ["build_serving_db.py", "--working-db", str(single),
                                    "--output", str(direct), "--report", str(report)]):
                builder_main()
            validate(direct)
            with contextlib.closing(sqlite3.connect(direct)) as a, contextlib.closing(sqlite3.connect(baseline)) as b:
                for table in ("relational_stores", "relational_prices", "dictionary",
                              "relational_frontend_index", "uuid_chunks", "shop_chunks", "history_chunks"):
                    self.assertEqual(a.execute(f"SELECT * FROM {table}").fetchall(),
                                     b.execute(f"SELECT * FROM {table}").fetchall(), table)
            self.assertTrue(report.is_file())
            with contextlib.closing(sqlite3.connect(baseline)) as a, contextlib.closing(sqlite3.connect(result)) as b:
                for table in ("relational_stores", "relational_prices", "dictionary", "relational_frontend_index",
                              "uuid_chunks", "shop_chunks", "history_chunks"):
                    self.assertEqual(a.execute(f"SELECT * FROM {table}").fetchall(),
                                     b.execute(f"SELECT * FROM {table}").fetchall(), table)
