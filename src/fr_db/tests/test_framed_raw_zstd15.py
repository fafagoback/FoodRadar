"""Verify ZSTD-15 framed Raw archive, zero-recompression concat, and direct Range decode."""
import hashlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "src/fr_db"), str(ROOT / "frt/tests")]

from hf_index import RemoteRange, read_index
from raw_archive import FRAMED_RAW_FORMAT, FramedRawReader, FramedRawWriter
from raw_store_input import decode_store_task
from dynamic_input import load_raw_index,roster_digest,StoreInput


class FramedRawZstd15Tests(unittest.TestCase):
    def test_worker_frames_concat_and_direct_store_range_decode(self):
        sid1 = "ffffffff-ffff-4fff-8fff-ffffffffffff"
        sid2 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
        b1_a = b'{"data":{"title":"Store1"}}'
        b1_b = b'{"data":{"catalog":true}}'
        b2_a = b'{"data":{"title":"Store2"}}'
        feed_b = b'{"data":{"feedItems":[]}}'

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. Worker 0 compresses its own store into ZSTD-15 frames
            w0_frames = root / "w0.frames.zst"
            with FramedRawWriter(w0_frames) as w0:
                w0.add_store_group(sid1, [
                    ("stores/s1.body", b1_a, hashlib.sha256(b1_a).hexdigest()),
                    ("catalog/c1.body", b1_b, hashlib.sha256(b1_b).hexdigest()),
                ])
                w0_res = w0.finalize(batch_id="20261201120000")

            # 2. Runner 16 zero-recompression appends worker frames + adds feed/non-db
            cap_frames = root / "capture.frames.zst"
            cap_index = root / "capture.index.json.zst"
            with FramedRawWriter(cap_frames, cap_index) as master:
                master.add_non_db("feed/shard-00/p1/page-0001.body", feed_b, hashlib.sha256(feed_b).hexdigest())
                master.append_verified_worker_frames(
                    w0_frames,
                    w0_res["index"],
                    {
                        "stores/s1.body": hashlib.sha256(b1_a).hexdigest(),
                        "catalog/c1.body": hashlib.sha256(b1_b).hexdigest(),
                    },
                )
                master.add_store_group(sid2, [
                    ("stores/s2.body", b2_a, hashlib.sha256(b2_a).hexdigest()),
                ])
                final_res = master.finalize(batch_id="20261201120000")

            self.assertEqual(len(final_res["index"]["stores"]), 2)
            self.assertIn("feed/shard-00/p1/page-0001.body", final_res["index"]["non_db_responses"])

            # 3. Full lossless readback via FramedRawReader
            with FramedRawReader(cap_frames, cap_index) as reader:
                self.assertEqual(reader.extractfile("stores/s1.body").read(), b1_a)
                self.assertEqual(reader.extractfile("catalog/c1.body").read(), b1_b)
                self.assertEqual(reader.extractfile("stores/s2.body").read(), b2_a)
                self.assertEqual(reader.extractfile("feed/shard-00/p1/page-0001.body").read(), feed_b)

            # 4. Direct DB worker Range decode (1 HTTP Range per store frame)
            with cap_index.open("rb") as f:
                idx = read_index(f)
            self.assertEqual(idx["format"], "foodradar-raw-frames-index-v2")
            raw_bytes = cap_frames.read_bytes()
            range_calls = []

            def read_range(offset, size):
                range_calls.append((offset, size))
                return raw_bytes[offset:offset + size]

            task1 = {
                "batch_id": "20261201120000",
                "excluded": False,
                "captures": [{"store_uuid": sid1, "store_url": "https://www.ubereats.com/tw/store/a/" + sid1,
                              "success": True, "response_path": "stores/s1.body",
                              "catalog_complete": True,
                              "catalog_responses": [{"path": "catalog/c1.body"}]}],
                "responses": idx["stores"][sid1],
            }
            with patch("raw_capture._decode_verified_store",
                       side_effect=lambda row, sid, batch, body, pages: {"store_uuid": sid, "body": body, "pages": pages}):
                doc, excluded = decode_store_task(task1, read_range)
            self.assertFalse(excluded)
            self.assertEqual(doc["body"], b1_a)
            self.assertEqual(doc["pages"], [b1_b])
            self.assertEqual(len(range_calls), 1)  # 2 responses in 1 store frame = 1 Range call!

    def test_direct_manifest_index_and_empty_store(self):
        sid="11111111-1111-4111-8111-111111111111"
        failed="22222222-2222-4222-8222-222222222222"
        batch="20261201120000"
        body=b'{"data":{"title":"test"}}'
        sha=hashlib.sha256(body).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            with FramedRawWriter(root/"worker.zst") as writer:
                writer.add_store_group(sid,[("stores/a.body",body,sha)])
                writer.add_store_group(failed,[])
                worker=writer.finalize()
            with FramedRawWriter(root/"capture.frames.zst",root/"capture.index.json.zst") as writer:
                writer.append_verified_worker_frames(io.BytesIO((root/"worker.zst").read_bytes()),worker["index"],{"stores/a.body":sha})
                result=writer.finalize(batch_id=batch)
            self.assertEqual(result["index"]["stores"][failed],{})
            index={"path":"Raw/"+batch+"/capture.index.json.zst","sha256":result["index_sha256"],"bytes":(root/"capture.index.json.zst").stat().st_size}
            frames={"path":"Raw/"+batch+"/capture.frames.zst","sha256":result["frames_sha256"]}
            manifest={"format":"foodradar-immutable-http-body-v2","batch_id":batch,"complete":True,
                      "archive_path":frames["path"],"frames_sha256":frames["sha256"],
                      "index_path":index["path"],"index_sha256":index["sha256"],
                      "responses":{"stores/a.body":sha},
                      "stores":[{"store_uuid":sid,"store_url":"https://www.ubereats.com/tw/store/a/"+sid,"success":True,"response_path":"stores/a.body"}]}
            manifest_file=root/"manifest.json"
            manifest_file.write_text(json.dumps(manifest))
            # Complete fixture uses only successful store; test empty store survival separately.
            with FramedRawWriter(root/"ok.frames.zst",root/"ok.index.zst") as writer:
                writer.add_store_group(sid,[("stores/a.body",body,sha)])
                ok=writer.finalize(batch_id=batch)
            index.update(sha256=ok["index_sha256"],bytes=(root/"ok.index.zst").stat().st_size)
            frames["sha256"]=ok["frames_sha256"]
            manifest.update(index_sha256=index["sha256"],frames_sha256=frames["sha256"])
            manifest_file.write_text(json.dumps(manifest))
            receipt={"format":"foodradar-raw-index-v2","batch_id":batch,"index":index,"frames":frames,
                     "manifest":{"path":"Raw/"+batch+"/manifest.json","bytes":manifest_file.stat().st_size,
                                 "sha256":hashlib.sha256(manifest_file.read_bytes()).hexdigest()}}
            plan={"repo":"test","source_rosters":{batch:roster_digest([sid])},"staged":{batch:receipt}}
            with patch("dynamic_input.hf_hub_download",side_effect=lambda repo,path,**kw: str(manifest_file if path.endswith("manifest.json") else root/"ok.index.zst")):
                tasks=load_raw_index(plan,batch,receipt)
            self.assertEqual(tasks[sid]["batch_id"],batch)
            self.assertEqual(tasks[sid]["responses"]["stores/a.body"][4],sha)
            frames["local"]="ok.frames.zst"
            plan["selected_batches"]=[batch]
            with patch("dynamic_input.INPUT_ROOT",root):
                self.assertIsNone(StoreInput(plan,{batch:{failed:{"captures":[]}}},None).raw(failed,batch))

    def test_partial_sb_commit_selects_only_durable_store_frames(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            a,b=b"accepted",b"requeued"
            sha_a,sha_b=hashlib.sha256(a).hexdigest(),hashlib.sha256(b).hexdigest()
            with FramedRawWriter(root/"worker.zst") as writer:
                writer.add_store_group("a",[("a.body",a,sha_a)])
                writer.add_store_group("b",[("b.body",b,sha_b)])
                idx=writer.finalize()["index"]
            with FramedRawWriter(root/"capture.frames.zst",root/"capture.index.json.zst") as writer:
                writer.append_verified_worker_frames(root/"worker.zst",idx,{"a.body":sha_a,"b.body":sha_b},selected_stores={"b"})
                writer.add_store_group("a",[("a.body",a,sha_a)])
                final=writer.finalize(batch_id="20261201120000")
            self.assertEqual(set(final["index"]["stores"]),{"a","b"})
            self.assertEqual(final["index"]["stores"]["b"]["b.body"][0],0)
            with FramedRawReader(root/"capture.frames.zst",root/"capture.index.json.zst") as reader:
                self.assertEqual(reader.extractfile("a.body").read(),a)
                self.assertEqual(reader.extractfile("b.body").read(),b)

    def test_stream_rejects_unindexed_tail(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            data=b"body"
            sha=hashlib.sha256(data).hexdigest()
            with FramedRawWriter(root/"worker.zst") as writer:
                writer.add_store_group("store",[("a.body",data,sha)])
                index=writer.finalize()["index"]
            with self.assertRaisesRegex(ValueError,"tail"):
                with FramedRawWriter(root/"master.zst") as writer:
                    writer.append_verified_worker_frames(io.BytesIO((root/"worker.zst").read_bytes()+b"x"),index,{"a.body":sha})
    def test_remote_range_allows_framed_raw_only(self):
        r = RemoteRange("hub-google/Foodradar-TW", "Raw/20261201120000/capture.frames.zst")
        self.assertTrue(r.url.endswith("/Raw/20261201120000/capture.frames.zst"))
        with self.assertRaisesRegex(ValueError, "Unsafe staging path"):
            RemoteRange("hub-google/Foodradar-TW", "Raw/20261201120000/other.zst")


if __name__ == "__main__":
    unittest.main()
