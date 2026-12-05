"""End-to-end offline checks for store result integrity and failed-wave takeover."""
from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

import zstandard as zstd

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
sys.path.insert(0,str(ROOT/"scripts"))
from db_stage_merge import read_verified_documents


def write_fixture(base,artifact,rows):
    folder=base/artifact
    folder.mkdir(parents=True,exist_ok=True)
    payloads={}
    with (folder/"documents.jsonl.zst").open("wb") as output:
        with zstd.ZstdCompressor(level=3).stream_writer(output,closefd=False) as writer:
            for uuid in rows:
                raw=(json.dumps({"store_uuid":uuid,
                                 "document":{"store_uuid":uuid,"batch_id":"20261126072649"}},
                                ensure_ascii=False,separators=(",",":"))+"\n").encode("utf-8")
                writer.write(raw)
                payloads[uuid]=hashlib.sha256(raw).hexdigest()
    return payloads


class StageMergeTests(unittest.TestCase):
    def test_verify_exact_per_store_sha(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)
            hashes=write_fixture(path,"db-worker-123-01",["one","two"])
            results=[{"store_uuid":sid,"status":"completed",
                      "result":{"artifact":"db-worker-123-01","sha256":sha}}
                     for sid,sha in hashes.items()]
            spool,failures=read_verified_documents(path,results)
            try:
                self.assertEqual(len(spool),2)
                self.assertEqual({doc["store_uuid"] for doc in spool},{"one","two"})
                self.assertEqual(failures,[])
            finally:
                spool.close()

    def test_ignores_uncommitted_retry_artifact(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)
            write_fixture(path,"db-worker-123-01",["one"])
            hashes=write_fixture(path,"db-worker-123-01-w01",["one"])
            result=[{"store_uuid":"one","status":"completed",
                     "result":{"artifact":"db-worker-123-01-w01",
                               "sha256":hashes["one"]}}]
            spool,_=read_verified_documents(path,result)
            try:self.assertEqual(len(spool),1)
            finally:spool.close()

    def test_rejects_tampered_record(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)
            write_fixture(path,"db-worker-123-01",["one"])
            rows=[{"store_uuid":"one","status":"completed",
                   "result":{"artifact":"db-worker-123-01",
                             "sha256":"0"*64}}]
            with self.assertRaises(ValueError):
                read_verified_documents(path,rows)

    def test_rejects_missing_record(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)
            write_fixture(path,"db-worker-123-01",["one"])
            rows=[{"store_uuid":"two","status":"completed",
                   "result":{"artifact":"db-worker-123-01",
                             "sha256":"0"*64}}]
            with self.assertRaises(RuntimeError):
                read_verified_documents(path,rows)



class CompactRegistryTests(unittest.TestCase):
    def test_artifact_proof_without_full_registry(self):
        import hashlib,json,tempfile
        from pathlib import Path
        from unittest.mock import Mock
        from fr_db.db_16 import artifact_registry
        name="frt-db-output-test"
        records=[{"store_uuid":"a","sha256":"a"*64},{"store_uuid":"b","sha256":"b"*64}]
        digest=hashlib.sha256("\n".join(r["store_uuid"]+":"+r["sha256"] for r in records).encode()).hexdigest()
        pool=Mock()
        pool.artifact_digests.return_value={"mode":"artifact_digest_v1","groups":[{"artifact":name,"count":2,"sha256":digest}]}
        plan={"weights":{"a":1,"b":1},"stores":2,"source_run_id":"1"}
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/name;path.mkdir()
            (path/"finalize.json").write_text(json.dumps({"artifact":name,"source_run_id":"1","stores":records}))
            self.assertEqual(len(artifact_registry(Path(d),pool,plan)),2)
            pool.results.assert_not_called()
            pool.artifact_digests.return_value["groups"][0]["sha256"]="0"*64
            pool.results.return_value=iter([{"store_uuid":"a"}])
            self.assertEqual(artifact_registry(Path(d),pool,plan),[{"store_uuid":"a"}])
            pool.results.assert_called_once()

if __name__=="__main__":
    unittest.main()
