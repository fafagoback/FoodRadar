"""Unit tests for compact-web-v2 lossless serving SQLite compaction."""
import contextlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from build_compact_web_db import build_web_db
from compact_checkpoint import create
from compact_direct import open_collection
from compact_web_v2 import (
    INVENTORY_SOURCE,
    build_direct_compact_web_v2,
    col_decode,
    col_encode,
    front_decode_utf8,
    front_encode_utf8,
    num_dec,
    num_enc,
    short_url_dec,
    short_url_enc,
)
from compact_web_v2_codecs import (
    adaptive_cjk_build_table,
    adaptive_cjk_decode,
    adaptive_cjk_encode,
    compact_num_dec,
    compact_num_enc,
    front_decode_bytes,
    front_encode_bytes,
    leb128_decode,
    leb128_encode,
    pack_uuids_122,
    unpack_uuids_122,
    zigzag_leb128_decode,
    zigzag_leb128_encode,
)
from publish_relational_overlay_v9 import validate
from relational_overlay_v9 import build as build_overlay
from serving_state import ensure_schema_and_migrations
from slim_relational_sqlite import slim


class TestCompactWebV2(unittest.TestCase):
    def test_front_coding_handles_unicode_emojis_and_long_prefixes(self):
        words = sorted([
            "",
            "🔥招牌大雞排",
            "🔥招牌大雞排（辣味）",
            "🍱商業午餐A\x00特選",
            "🍱商業午餐B",
            "超長前綴" * 90 + "甲",
            "超長前綴" * 90 + "乙",
        ])
        encoded = front_encode_utf8(words)
        self.assertEqual(front_decode_utf8(encoded), words)

    def test_column_and_number_codecs_are_lossless(self):
        for sample in (
            [],
            [42] * 30,
            [0, 1, 1, 0, 1, 0, 0, 1, 1],
            [10, 12, 15, 19, 20, 25],
            [0, 5, 255, 128, 64],
            [-1, -1, -1, -1, [15000], -1, -2],
        ):
            self.assertEqual(col_decode(col_encode(sample), len(sample)), sample)

        for v in (None, 0.0, 44.5, 120.0, 33.333333333333336):
            self.assertEqual(num_dec(num_enc(v)), v)

        for u in (
            None,
            "",
            "https://www.ubereats.com/tw/store/demo/abc",
            "https://www.ubereats.com/tw/store/!bang",
            "https://example.com/other",
        ):
            self.assertEqual(short_url_dec(short_url_enc(u)), u)

    def test_v3_codecs_are_lossless(self):
        ints = [0, 1, 127, 128, 16384, 102528]
        self.assertEqual(leb128_decode(leb128_encode(ints), len(ints)), ints)
        sints = [0, -1, 1, -128, 127, -62664, 62664]
        self.assertEqual(zigzag_leb128_decode(zigzag_leb128_encode(sints), len(sints)), sints)

        for v in (None, 0, 100, 12000, 4450, [33.333333333333336]):
            self.assertEqual(compact_num_dec(compact_num_enc(v)), v)

        uuids = [uuid.uuid4().bytes, uuid.uuid5(uuid.NAMESPACE_URL, "a").bytes, uuid.uuid1().bytes, b"fallback-str"]
        self.assertEqual(unpack_uuids_122(pack_uuids_122(uuids)), uuids)

        samples = ["🔥脆皮雞排", "招牌紅茶拿鐵(大)", "🍱商業午餐A", ""]
        c1, c2 = adaptive_cjk_build_table(samples)
        encoded_bytes = [adaptive_cjk_encode(s, c1, c2) for s in samples]
        self.assertEqual([adaptive_cjk_decode(b, c1, c2) for b in front_decode_bytes(front_encode_bytes(encoded_bytes))], samples)

        sparse = [0] * 20 + [99] + [0] * 15 + [42] + [0] * 10
        enc_col = col_encode(sparse, allow_split_ex=True)
        self.assertEqual(col_decode(enc_col, len(sparse)), sparse)

    def test_end_to_end_slim_and_publish_validation_preserves_counts_and_all_fields(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src_db = root / "source.db"
            compact_db = root / "compact.db"
            serving_db = root / "serving.db"

            s1 = str(uuid.uuid4())
            s2 = str(uuid.uuid4())
            p1 = str(uuid.uuid4())
            p2 = str(uuid.uuid5(uuid.NAMESPACE_URL, "sku-2"))
            p3 = str(uuid.uuid4())
            sec1 = str(uuid.uuid4())
            promo1 = str(uuid.uuid4())
            batch = "20261130092537"
            now = "2026-11-30T09:25:37+08:00"
            prev = "2026-11-25T09:25:37+08:00"

            with contextlib.closing(sqlite3.connect(src_db)) as db:
                ensure_schema_and_migrations(db)
                db.execute("INSERT INTO metadata VALUES('latest_batch', ?)", (batch,))
                db.execute("INSERT INTO crawl_batches VALUES(?,?,?,?,0,0)", (batch, now, 2, 3))
                db.execute(
                    """INSERT INTO stores(store_uuid,name,address,city,locality,latitude,longitude,
                       rating,review_count,order_url,first_seen,last_seen,status,missing_streak,state_hash,is_open)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (s1, "好味雞排", "台北市信義區1號", "台北市", "信義區", 25.03, 121.56, 4.8, 120,
                     "https://www.ubereats.com/tw/store/good/123", prev, now, "active", 0, "h1", 1),
                )
                db.execute(
                    """INSERT INTO stores(store_uuid,name,address,city,locality,latitude,longitude,
                       rating,review_count,order_url,first_seen,last_seen,status,missing_streak,state_hash,is_open)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (s2, "打烊小館", "台北市大安區2號", "台北市", "大安區", 25.02, 121.54, 4.5, 50,
                     "https://www.ubereats.com/tw/store/closed/456", prev, now, "active", 0, "h2", 0),
                )
                cw1 = json.dumps({
                    "is_available": True,
                    "is_sold_out": False,
                    "availability_state": "AVAILABLE",
                    "display_original_price_cents": 15000,
                    "native_promo_type": "SAME_SKU_BXGY",
                    "promotion_uuid": promo1,
                    "section_uuids": [sec1],
                    "subsection_uuids": [sec1],
                })
                db.execute(
                    """INSERT INTO products(store_uuid,product_uuid,product_name,category,description,
                       price,quantity,promo_type,effective_price,order_url,first_seen,last_seen,status,
                       missing_streak,state_hash,recent_prices,price_novel_vs_previous_3,reference_price,
                       discount_amount,discount_pct,is_price_deal,price_direction,is_price_drop,
                       price_change_amount,price_change_percent,is_open,seven_day_reference_price,
                       seven_day_discount_pct,seven_day_discount_amount,seven_day_is_price_deal,
                       menu_quote_price,menu_quote_effective_price,menu_quote_promo_type,
                       menu_quote_quantity,delivery_available,catalog_web,verified_discount_pct,
                       price_evidence_status,listing_started_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (s1, p1, "🔥脆皮雞排", "炸物", "現炸酥脆", 100.0, 2, "買1送1", 50.0,
                     "https://www.ubereats.com/tw/store/good/123", prev, now, "active",
                     0, "ph1", "[100.0]", 0, 100.0, 50.0, 50.0, 1, "down", 1, 50.0, 50.0, 1,
                     100.0, 50.0, 50.0, 1, 100.0, 50.0, "買1送1", 2, 1, cw1, 50.0, "VERIFIED_MENU", now),
                )
                # Inactive product in s1 (counts toward total_menu_items & links, pruned from detail chunks)
                db.execute(
                    """INSERT INTO products(store_uuid,product_uuid,product_name,category,description,
                       price,quantity,promo_type,effective_price,order_url,first_seen,last_seen,status,
                       state_hash,is_open,price_evidence_status,listing_started_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (s1, p2, "舊季節商品", "季節", "已下架", 80.0, 1, "無", 80.0,
                     "https://www.ubereats.com/tw/store/good/123", prev, prev, "inactive", "ph2", 0, "VERIFIED_MENU", prev),
                )
                # Closed-store product in s2
                db.execute(
                    """INSERT INTO products(store_uuid,product_uuid,product_name,category,description,
                       price,quantity,promo_type,effective_price,order_url,first_seen,last_seen,status,
                       state_hash,is_open,price_evidence_status,listing_started_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (s2, p3, "宵夜炒飯", "主食", "晚間供應", 120.0, 1, "無", 120.0,
                     "https://www.ubereats.com/tw/store/closed/456", prev, now, "active", "ph3", 1, "VERIFIED_MENU", prev),
                )
                db.execute(
                    """INSERT INTO product_price_observations
                       (batch_id,store_uuid,product_uuid,observed_at,menu_price_cents,promotion_type,
                        buy_quantity,free_quantity,received_quantity,original_total_cents,payable_total_cents,source_hash)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (batch, s1, p1, now, 10000, "SAME_SKU_BXGY", 1, 1, 2, 20000, 10000, "sh1"),
                )
                db.commit()

            create(src_db, compact_db)
            col = open_collection([compact_db])
            try:
                build_overlay(col, serving_db)
            finally:
                col.close()

            slim_report = slim(serving_db, defer_final_validation=False)
            self.assertEqual(slim_report["inventory_source"], INVENTORY_SOURCE)
            self.assertEqual(slim_report["product_links"], 3)
            self.assertEqual(slim_report["searchable_links"], 1)

            pub_meta = validate(serving_db)
            self.assertEqual(pub_meta["format"], "foodradar-relational-overlay-v9")
            self.assertEqual(pub_meta["counts"]["stores"], 2)
            self.assertEqual(pub_meta["counts"]["links"], 3)
            self.assertEqual(pub_meta["counts"]["searchable_links"], 1)

            direct_db = root / "direct.db"
            col = open_collection([compact_db])
            try:
                direct_stats = build_direct_compact_web_v2(col, direct_db)
            finally:
                col.close()

            self.assertEqual(direct_stats["inventory_source"], INVENTORY_SOURCE)
            self.assertEqual(direct_stats["product_links"], 3)
            self.assertEqual(direct_stats["searchable_links"], 1)

            direct_meta = validate(direct_db)
            self.assertEqual(direct_meta["format"], pub_meta["format"])
            self.assertEqual(direct_meta["counts"], pub_meta["counts"])

            # Same verified checkpoint, isolated V10 candidate; no live publication.
            from fr_db.delivery_projection import project_verified_discovery
            from compact_web_v10 import decode_product_block
            import zstandard as zstd
            from compact_web_v2_codecs import _unpack
            sys.path.insert(0, str(ROOT / "src/fr_db"))
            from build_serving_db import build_serving_db
            identity = {"batch_id":batch,"source_run_id":"123","source_sha":"a"*40,
                        "discovery_sha256":"b"*64,"raw_receipt_sha256":"c"*64}
            shared = {"run_id":"123","source_sha":"a"*40,"feed_pages":1,
                      "discovery_coverage":{"plan":[{"id":"p","latitude":25.03,"longitude":121.56}],
                      "reports":[{"point_id":"p","pages":1,"stores":2}]}}
            roster = project_verified_discovery(shared,{s:{"store_uuid":s,
                        "discovered_points":[{"point_id":"p","lat":25.03,"lon":121.56}]}
                        for s in (s1,s2)},identity)
            v10 = root / "v10-candidate.db"
            col = open_collection([compact_db])
            try:
                report = build_serving_db(col,v10,serving_format="v10",
                                          delivery_roster=roster,delivery_identity=identity)
            finally:
                col.close()
            self.assertEqual(report["stores"],2)
            self.assertEqual(report["product_links"],3)
            self.assertEqual(report["searchable_links"],1)
            self.assertEqual(report["product_blocks"],1)
            with contextlib.closing(sqlite3.connect(v10)) as candidate, contextlib.closing(sqlite3.connect(direct_db)) as baseline:
                self.assertEqual(candidate.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0],8)
                for table in ("relational_stores","relational_prices"):
                    self.assertEqual(candidate.execute(f"SELECT * FROM {table} ORDER BY id").fetchall(),
                                     baseline.execute(f"SELECT * FROM {table} ORDER BY id").fetchall())
                self.assertEqual(candidate.execute("SELECT COUNT(*) FROM relational_frontend_index WHERE key='shops'").fetchone()[0],0)
                blob=candidate.execute("SELECT payload FROM relational_frontend_index WHERE key LIKE 'products:deal:%'").fetchone()[0]
                row=decode_product_block(_unpack(zstd.ZstdDecompressor().decompress(blob)))[0]
                self.assertEqual(row[1],0)
                self.assertEqual(num_dec(row[6]),50)
                self.assertEqual(num_dec(row[7]),50)
                self.assertIsNone(row[11])  # no preceding higher observation
                self.assertEqual(str(row[12][0]),p1)
            with self.assertRaises(ValueError):
                validate(v10)  # production V9 gate must reject a candidate
            import os, shutil
            export = os.getenv("FRT_V10_TEST_DIR")
            if export:
                dest = Path(export)
                dest.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(v10,dest/"v10.db")
                shutil.copyfile(direct_db,dest/"v9.db")
                (dest/"fixture.json").write_text(json.dumps({"store":s1,"product":p1,"batch":batch}),encoding="utf-8")

            cli_db = root / "cli_direct.db"
            report_path = root / "cli_direct_report.json"
            cli_report = build_web_db(
                compact_db,
                cli_db,
                report=report_path,
                defer_final_validation=False,
            )
            self.assertTrue(report_path.exists())
            saved_report = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertEqual(cli_report["sha256"], saved_report["sha256"])
            self.assertEqual(len(saved_report["sha256"]), 64)
            self.assertEqual(saved_report["product_links"], 3)
            self.assertEqual(saved_report["searchable_links"], 1)
            validate(cli_db)

            with (
                contextlib.closing(sqlite3.connect(serving_db)) as db_overlay,
                contextlib.closing(sqlite3.connect(direct_db)) as db_direct,
            ):
                for table in (
                    "relational_stores",
                    "relational_prices",
                    "dictionary",
                    "relational_frontend_index",
                    "uuid_chunks",
                    "shop_chunks",
                    "history_chunks",
                ):
                    self.assertEqual(
                        db_direct.execute(f"SELECT * FROM {table}").fetchall(),
                        db_overlay.execute(f"SELECT * FROM {table}").fetchall(),
                        f"Mismatch in table {table}",
                    )


if __name__ == "__main__":
    unittest.main()
