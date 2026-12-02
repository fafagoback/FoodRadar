import tempfile,unittest,sys,hashlib
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[3]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db")]
from dynamic_input import StoreInput,local_file
class ArtifactInputTests(unittest.TestCase):
    def test_local_range_no_http(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"pack.zst";path.write_bytes(b"0123456789")
            item={"local":"pack.zst","path":"Raw/pack.zst","sha256":hashlib.sha256(path.read_bytes()).hexdigest(),"bytes":10}
            with patch("dynamic_input.INPUT_ROOT",Path(tmp)),patch("dynamic_input.RemoteRange",side_effect=AssertionError("HF forbidden")):
                inp=StoreInput({"selected_batches":["b"],"staged":{"b":{"frames":item}}},{},None)
                self.assertEqual(inp.reader(item["path"])(3,4),b"3456")
                with self.assertRaises(ValueError):inp.reader(item["path"])(9,2)
                path.write_bytes(b"0123456788")
                with self.assertRaises(ValueError):local_file(item)
