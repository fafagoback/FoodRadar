"""Verify independent DB refill, live source-cache safety and durable output."""
import hashlib
import json
import sys
import tempfile
import threading
import unittest
from collections import deque
from pathlib import Path
from unittest.mock import patch

import zstandard as zstd

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
import db_stage_worker as worker


class ParallelDBWorkerTests(unittest.TestCase):
    def test_db_stage_uses_live_checkpoint_worker(self):
        import inspect
        from db_task_pool import DBTaskPool
        self.assertNotIn("heartbeat", inspect.getsource(worker.work).lower())
        self.assertFalse(hasattr(DBTaskPool, "heartbeat"))
        workflow=(ROOT/".github/workflows/crawl.yml").read_text(encoding="utf-8")
        db_section=workflow.split("  db_workers:",1)[1].split("  db_recovery_plan:",1)[0]
        self.assertNotIn("heartbeat", db_section.lower())
        self.assertIn("pool-worker.yml",db_section)
        action=(ROOT/".github/actions/fr-pool-worker/action.yml").read_text()
        self.assertIn("./.github/actions/fr-dynamic-crawl",action)
        self.assertIn("phase: db",db_section)
        self.assertIn("fr-db-historical-inputs",action)
        self.assertNotIn("python src/fr_db/db_worker.py finalize",db_section)

    def test_refills_while_slow_store_runs_and_preserves_live_source(self):
        batch="20261129201029"
        sources=["fr-worker-a","fr-worker-b","fr-worker-c"]
        claims=deque({"store_uuid":str(i),"lease_token":"lease-"+str(i),
                      "source":{"artifact":name,"task_folder":"shop-"+str(i)}}
                     for i,name in enumerate(sources))
        class Pool:
            def claim(self,index,preferred):
                return {"claimed":claims.popleft()} if claims else {"claimed":None,"ready":0}
            def fail(self,*args):
                raise AssertionError("unexpected store failure: "+str(args))
        pool=Pool()
        first_started=threading.Event()
        third_started=threading.Event()
        seen=[]
        def artifact(source,root,source_run):
            folder=root/source["artifact"]
            (folder/"tasks"/source["task_folder"]).mkdir(parents=True,exist_ok=True)
            return folder
        def decode(folder,claim,batch):
            sid=claim["store_uuid"]
            seen.append(sid)
            if sid=="0":
                first_started.set()
                if not third_started.wait(5):
                    raise RuntimeError("free slot was not refilled")
                if not folder.is_dir():
                    raise RuntimeError("active source cache was evicted")
            elif sid=="1":
                if not first_started.wait(5):
                    raise RuntimeError("stores were not processed concurrently")
            else:
                third_started.set()
            return {"store_uuid":sid,"batch_id":batch},None
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(worker,"ROOT",Path(tmp)), \
             patch.object(worker,"DBTaskPool",return_value=pool), \
             patch.object(worker.os,"sched_getaffinity",return_value={0,1},create=True), \
             patch.object(worker,"get_artifact",side_effect=artifact), \
             patch.object(worker,"decode_task",side_effect=decode), \
             patch.dict(worker.os.environ,{"GITHUB_RUN_ID":"123","FR_DB_WAVE":"0"}):
            worker.work(1,"123",batch,{"artifacts":sources},pool)
            output=Path(tmp)/"data/db-worker-01"
            manifest=json.loads((output/"finalize.json").read_text())
            with (output/"documents.jsonl.zst").open("rb") as file:
                with zstd.ZstdDecompressor().stream_reader(file) as reader:
                    lines=reader.read().splitlines(keepends=True)
            hashes={json.loads(line)["store_uuid"]:hashlib.sha256(line).hexdigest()
                    for line in lines}
            self.assertEqual(hashes,{r["store_uuid"]:r["sha256"] for r in manifest["stores"]})
            self.assertEqual(set(hashes),{"0","1","2"})
            self.assertEqual(len(seen),3)
            self.assertTrue(third_started.is_set())


if __name__=="__main__":
    unittest.main()
