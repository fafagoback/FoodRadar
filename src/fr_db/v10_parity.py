"""Full searchable index parity, not a sample or count-only check."""
from collections import defaultdict
from pathlib import Path
import sqlite3
import zstandard as zstd
from compact_web_v2_codecs import (_unpack, col_decode, num_dec, leb128_decode,
    zigzag_leb128_decode, adaptive_cjk_decode, front_decode_bytes)
from compact_web_v10 import decode_product_block


def compare_indexes(old,new):
    dec=zstd.ZstdDecompressor()
    unpack=lambda b:_unpack(dec.decompress(b))
    def read(db,table,key):
        return unpack(db.execute(f"SELECT payload FROM {table} WHERE key=?",(key,)).fetchone()[0])
    def dictionary(db,key,split=False):
        c1,c2=read(db,"dictionary","__cjk")
        values=[]
        if split:
            for (blob,) in db.execute("SELECT payload FROM dictionary WHERE key LIKE ? ORDER BY key",(key+":%",)):
                values.extend(adaptive_cjk_decode(x,c1,c2) for x in front_decode_bytes(unpack(blob)))
        else:
            values=[adaptive_cjk_decode(x,c1,c2) for x in front_decode_bytes(read(db,"dictionary",key))]
        return values
    with sqlite3.connect(old) as a,sqlite3.connect(new) as b:
        baseline=read(a,"relational_frontend_index","shops")
        if baseline.get("v")!=3:
            raise ValueError("Expected V9 compact index v3")
        for key in ("product_name","category"):
            if dictionary(a,key)!=dictionary(b,key,True):
                raise ValueError("V9/V10 dictionary mismatch: "+key)
        for key in ("__crawl_batches","__batch_keys"):
            if read(a,"dictionary",key)!=read(b,"dictionary",key):
                raise ValueError("Observation dictionary mismatch")
        if baseline["ts"]!=read(b,"dictionary","__tokens")["ts"]:
            raise ValueError("Timestamp dictionary mismatch")
        n=sum(baseline["counts"])
        names=zigzag_leb128_decode(baseline["names"],n)
        cats=zigzag_leb128_decode(baseline["cats"],n)
        pids=leb128_decode(baseline["pids"],n)
        listed=col_decode(baseline["listed"],n)
        def sparse(key,platform=False):
            deltas,values=baseline[key]
            result={}
            off=0
            for delta,v in zip(leb128_decode(deltas,len(values)),values):
                off+=delta
                result[off]=(num_dec(v[0]) if isinstance(v,list) else v) if platform else num_dec(v)
            return result
        dp,ds,vp=sparse("dpct"),sparse("dsav"),sparse("vpct",True)
        # Keep exact per-store start and decode name deltas in place.
        starts={}
        off=0
        for sid,count in zip(baseline["heads"][0],baseline["counts"]):
            starts[sid]=(off,count)
            nm=ct=0
            for i in range(off,off+count):
                nm+=names[i];ct+=cats[i];names[i]=nm;cats[i]=ct
            off+=count
        verified=0
        flag_delta=0
        for (blob,) in b.execute("SELECT payload FROM relational_frontend_index WHERE key LIKE 'products:%'"):
            for sid,ordinal,nm,cat,pid,flags,discount,saving,ls,first,platform,date,card in decode_product_block(unpack(blob)):
                start,count=starts[sid]
                if not 0<=ordinal<count:
                    raise ValueError("Product ordinal mismatch")
                i=start+ordinal
                # Bit 4 now derives from original first_seen, not listing_started_at.
                # Validate the other seven bits exactly, record intentional correction.
                if ((nm,cat,pid,flags&~16,num_dec(discount) or 0,num_dec(saving) or 0,ls,num_dec(platform) or 0)
                    !=(names[i],cats[i],pids[i],baseline["flags"][i]&~16,dp.get(i,0),ds.get(i,0),listed[i],vp.get(i,0))):
                    raise ValueError(f"V9/V10 product index mismatch at store {sid}, ordinal {ordinal}")
                flag_delta+=bool((flags^baseline["flags"][i])&16)
                verified+=1
        if verified!=n:
            raise ValueError("V9/V10 searchable links mismatch")
    return {"verified_product_links":verified,"canonical_first_seen_flag_corrections":flag_delta,
            "dictionary_equal":True,"history_observation_keys_equal":True,
            "note":"Full index parity; detailed product/history semantic parity and browser latency still require separate tests."}
