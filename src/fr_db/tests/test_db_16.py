import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
import zstandard as zstd

ROOT=Path(__file__).resolve().parents[3]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db"),str(ROOT/"tests"),str(ROOT/"src/fr_db/tests")]
from db_16 import merge_artifacts
from db_store_result import compute_store
from test_db_store_result import SID,observation
from compact_direct import CompactStore


class WriteOnlyMergerTests(unittest.TestCase):
    def test_only_exact_finalized_rows_written_with_no_price_compute(self):
        b="20261125133219"
        payload={"store_uuid":SID,"shop":compute_store(SID,[(b,observation(100),False)])["shop"],
                 "counts":{b:{"stores":1,"products":1}}}
        line=(json.dumps(payload,ensure_ascii=False,separators=(",",":"))+"\n").encode()
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            artifact="frt-db-output-123-01"
            target=folder/artifact
            target.mkdir()
            (target/"stores.jsonl.zst").write_bytes(zstd.ZstdCompressor().compress(line))
            plan={"stores":1,"batch_id":b,"selected_batches":[b],"previous":None}
            registry=[{"status":"completed","store_uuid":SID,
                       "result":{"artifact":artifact,"sha256":hashlib.sha256(line).hexdigest()}}]
            report=merge_artifacts(folder,registry,folder/"working.sqlite",plan,flush_every=1)
            self.assertEqual(report["stores"],1)
            part=CompactStore(folder/"working.sqlite")
            try:
                self.assertEqual(part.metadata()["latest_batch"],b)
                self.assertEqual(part.read_shop(SID)[0]["store_uuid"],SID)
            finally:
                part.close()
            registry[0]["result"]["sha256"]="0"*64
            with self.assertRaisesRegex(ValueError,"corrupted"):
                merge_artifacts(folder,registry,folder/"bad.sqlite",plan,flush_every=1)

    def test_cross_store_worker_output_is_rejected(self):
        b="20261125133219"
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            artifact="frt-db-output-123-01"
            (folder/artifact).mkdir()
            payload={"store_uuid":SID,"shop":[{"store_uuid":"other"},[],[]],"counts":{}}
            data=(json.dumps(payload)+"\n").encode()
            (folder/artifact/"stores.jsonl.zst").write_bytes(zstd.ZstdCompressor().compress(data))
            registry=[{"status":"completed","store_uuid":SID,
                       "result":{"artifact":artifact,"sha256":hashlib.sha256(data).hexdigest()}}]
            with self.assertRaisesRegex(ValueError,"Cross-store"):
                merge_artifacts(folder,registry,folder/"working.sqlite",{
                    "stores":1,"selected_batches":[b],"batch_id":b})


if __name__=="__main__":
    unittest.main()
