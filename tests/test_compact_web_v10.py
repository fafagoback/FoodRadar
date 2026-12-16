import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from compact_web_v10 import group_for, is_new_dish, discount_start_at, BlockWriter, decode_product_block, GROUPS
from compact_web_v2_codecs import _unpack
import zstandard as zstd

class V10LayoutTests(unittest.TestCase):
    def test_groups_mutually_exclusive(self):
        for d in (False,True):
            for p in (False,True):
                for n in (False,True):
                    f=1|(2 if d else 0)
                    self.assertEqual(group_for(f,p,n),"deal" if d else "promo" if p else "new" if n else "normal")
    def test_cutoff_uses_canonical_first_seen(self):
        self.assertTrue(is_new_dish("2026-11-01","2026-11-28","2026-12-03"))
        self.assertFalse(is_new_dish("2026-11-01","2026-11-26","2026-12-03"))
        self.assertFalse(is_new_dish("2026-11-28","2026-11-29","2026-12-03"))
    def test_discount_date_requires_previous_higher_price(self):
        obs=[["a","2026-11-29T12:00:00+08:00"],["b","2026-12-01T12:00:00+08:00"],["c","2026-12-03T12:00:00+08:00"]]
        variants=[([10000,0,1,0,1,10000,10000],b"\x01"),([5000,0,1,0,1,5000,5000],b"\x06")]
        self.assertEqual(discount_start_at(variants,obs,50,obs[-1][1]),obs[1][1])
        self.assertIsNone(discount_start_at(variants[1:],obs,50,obs[-1][1]))
        self.assertIsNone(discount_start_at(variants,obs,40,obs[-1][1]))
    def test_block_round_trip_with_noncontiguous_ordinals(self):
        writer=BlockWriter(zstd.ZstdCompressor(level=1))
        rows=[[1,4,1,1,1,1,0,0,1,1,0,None,None],
              [1,7,2,1,2,65,0,0,1,1,0,None,None]]
        writer.add("normal",rows[0]);writer.add("promo",rows[1]);writer.finish()
        self.assertEqual(len(writer.directory),2)
        dec=zstd.ZstdDecompressor()
        actual=[]
        for blob in writer.payloads.values():
            actual.extend(decode_product_block(_unpack(dec.decompress(blob))))
        self.assertEqual(sorted(actual),sorted(map(tuple,rows)))
if __name__=="__main__":
    unittest.main()
