import hashlib
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from parallel_raw_merge import active_seconds, append_verified_parts


def fragment(root, sid, content, name=None):
    path = root / (sid + '.zst')
    path.write_bytes(content)
    sha = hashlib.sha256(content).hexdigest()
    name = name or sid + '.body'
    return SimpleNamespace(_closed=True, non_db_responses={}, _non_db_buf=[],
        frames_path=path, stores={sid: {name: [0, len(content), 0, len(content), sha]}},
        checks={name: sha}, raw_bytes=len(content)), sha


class ParallelMergeTest(unittest.TestCase):
    def test_15_parts_preserve_order_and_offsets(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with (root/'final').open('wb') as fp:
                fp.write(b'feed')
                writer = SimpleNamespace(_closed=False, _fp=fp, stores={}, checks={}, raw_bytes=4)
                data = [bytes([i])* (i+1) for i in range(15)]
                parts = [fragment(root, str(i), b) for i,b in enumerate(data)]
                append_verified_parts(writer, parts, 15)
                fp.write(b'tail')
                fp.flush()
                self.assertEqual((root/'final').read_bytes(), b'feed'+b''.join(data)+b'tail')
                self.assertEqual(writer.raw_bytes, 4+sum(map(len,data)))
                self.assertEqual([writer.stores[str(i)][str(i)+'.body'][0] for i in range(15)],
                                 [4+sum(map(len,data[:i])) for i in range(15)])

    def test_global_duplicate_store_and_response_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with (root/'final').open('wb') as fp:
                writer = SimpleNamespace(_closed=False, _fp=fp, stores={}, checks={}, raw_bytes=0)
                a = fragment(root, 'a', b'123', 'same.body')
                b = fragment(root, 'b', b'456', 'same.body')
                for parts in ([a,a], [a,b]):
                    with self.assertRaises(ValueError):
                        append_verified_parts(writer, parts, 15)
                    self.assertEqual(writer.stores, {})
                    self.assertEqual(fp.tell(), 0)

    def test_corrupted_fragment_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with (root/'final').open('wb') as fp:
                writer = SimpleNamespace(_closed=False, _fp=fp, stores={}, checks={}, raw_bytes=0)
                a = fragment(root, 'a', b'123')
                a[0].frames_path.write_bytes(b'456')
                with self.assertRaises(ValueError):
                    append_verified_parts(writer, [a], 15)
                self.assertEqual(writer.stores, {})

    def test_interval_union(self):
        self.assertEqual(active_seconds([(1,4),(2,3),(3,5),(7,9)]), 6)


if __name__ == '__main__':
    unittest.main()
