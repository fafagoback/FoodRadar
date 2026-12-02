import hashlib,os,sys,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[3]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db")]
import hf_plan
class HistoricalArtifactCache(unittest.TestCase):
    def test_hf_relative_symlink_is_materialized_as_regular_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            blob=root/"cache/blobs/sha";blob.parent.mkdir(parents=True);blob.write_bytes(b"immutable history")
            snapshot=root/"cache/snapshots/rev/state.zst";snapshot.parent.mkdir(parents=True)
            snapshot.symlink_to(os.path.relpath(blob,snapshot.parent))
            out=root/"artifact"
            item={"path":"State/state.zst","sha256":hashlib.sha256(blob.read_bytes()).hexdigest(),"bytes":blob.stat().st_size}
            with patch.object(hf_plan,"INPUT_ROOT",out),patch.object(hf_plan,"hf_hub_download",return_value=str(snapshot)):
                result=hf_plan.stage_historical("repo","token",item,"history/prior/state.zst")
                self.assertEqual(result["sha256"],item["sha256"])
                self.assertFalse((out/result["local"]).is_symlink())
                self.assertEqual((out/result["local"]).read_bytes(),blob.read_bytes())
            snapshot.unlink();blob.unlink()
            self.assertEqual((out/result["local"]).read_bytes(),b"immutable history")
    def test_copy_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source=root/"file";source.write_bytes(b"abc")
            with patch.object(hf_plan,"INPUT_ROOT",root/"dest"),patch.object(hf_plan.os,"link",side_effect=OSError("cross-device")):
                result=hf_plan.local_descriptor(source,"State/file","file")
                self.assertEqual((root/"dest/file").read_bytes(),b"abc")
                self.assertEqual(result["bytes"],3)
