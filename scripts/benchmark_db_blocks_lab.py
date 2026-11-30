"""Experimental lossless cross-store chunking of production SQLite shop data.
Runs only on the fr-db-size-lab branch. No publication, crawling or HF mutation.
"""
from __future__ import annotations
import hashlib, json, os, random, shutil, sqlite3, statistics, tempfile, time
from pathlib import Path
from urllib.request import urlopen
import msgpack
import zstandard as zstd
from huggingface_hub import hf_hub_download

URL = "https://huggingface.co/datasets/hub-google/FoodRadar/resolve/main/DB/current.json"
UNPACK=lambda b: msgpack.unpackb(b,raw=False,strict_map_key=False)
PACK=lambda x: msgpack.packb(x,use_bin_type=True)
DEC=zstd.ZstdDecompressor()

def same_obj(a,b):
    # Strong byte equality is required for raw mode. For records mode, compare
    # complete decoded object values with msgpack normalized serialization.
    return PACK(UNPACK(a))==PACK(UNPACK(b))

def build(db_path, records, size, level, mode, scratch):
    target=Path(scratch)/f"block-{size}-{level}-{mode}.db"
    shutil.copyfile(db_path,target)
    chunk_times=[]
    index={}
    c=zstd.ZstdCompressor(level=level,write_content_size=True)
    with sqlite3.connect(target) as db:
        db.execute("DROP TABLE shop_state")
        db.executescript("""
          CREATE TABLE shop_chunks (id INTEGER PRIMARY KEY,payload BLOB NOT NULL);
          CREATE TABLE shop_chunk_map (store BLOB PRIMARY KEY,chunk_id INTEGER NOT NULL,position INTEGER NOT NULL) WITHOUT ROWID;
        """)
        for group_start in range(0,len(records),size):
            group=records[group_start:group_start+size]
            data=[UNPACK(raw) if mode=="objects" else raw for _,raw in group]
            begin=time.perf_counter()
            blob=c.compress(PACK(data))
            chunk_times.append(time.perf_counter()-begin)
            cur=db.execute("INSERT INTO shop_chunks(payload) VALUES(?)",(blob,))
            chunk_id=cur.lastrowid
            db.executemany("INSERT INTO shop_chunk_map VALUES(?,?,?)",[(sid,chunk_id,i) for i,(sid,_) in enumerate(group)])
            for i,(sid,raw) in enumerate(group):index[sid]=(chunk_id,i,raw)
        db.commit()
        db.execute("PRAGMA page_size=1024")
        db.execute("VACUUM")
        assert db.execute("PRAGMA integrity_check").fetchone()[0]=="ok"
        actual=db.execute("SELECT COUNT(*) FROM shop_chunk_map").fetchone()[0]
        assert actual==len(records),(actual,len(records))
        validate=0
        samples=[]
        decoded={}
        # Every original store must survive the complete round trip.
        for sid,(chunk_id,position,raw) in index.items():
            if chunk_id not in decoded:
                blob=db.execute("SELECT payload FROM shop_chunks WHERE id=?",(chunk_id,)).fetchone()[0]
                decoded[chunk_id]=UNPACK(DEC.decompress(blob))
            result=decoded[chunk_id][position]
            if mode=="objects":
                assert PACK(result)==PACK(UNPACK(raw))
            else:assert result==raw
            validate+=1
        # Random cold-per-shop chunk inflation benchmark, excluding network.
        rng=random.Random(20261130)
        for sid in rng.sample(list(index), min(150,len(index))):
            chunk_id,position,raw=index[sid]
            t=time.perf_counter()
            blob=db.execute("SELECT payload FROM shop_chunks WHERE id=?",(chunk_id,)).fetchone()[0]
            v=UNPACK(DEC.decompress(blob))[position]
            assert (PACK(v)==PACK(UNPACK(raw))) if mode=="objects" else (v==raw)
            samples.append(1000*(time.perf_counter()-t))
        row=db.execute("SELECT SUM(LENGTH(payload)), COUNT(*) FROM shop_chunks").fetchone()
        map_bytes=db.execute("SELECT SUM(pgsize) FROM dbstat WHERE name='shop_chunk_map'").fetchone()[0]
        chunk_bytes=db.execute("SELECT SUM(pgsize) FROM dbstat WHERE name='shop_chunks'").fetchone()[0]
    return {"chunk_size":size,"zstd":level,"mode":mode,
            "bytes":target.stat().st_size,
            "chunk_payload_bytes":row[0],
            "chunks":row[1],"chunk_table_bytes":chunk_bytes,"map_table_bytes":map_bytes,
            "validated_stores":validate,"encode_seconds":round(sum(chunk_times),2),
            "cold_decode_p95_ms":round(sorted(samples)[int(.95*(len(samples)-1))],3),
            "cold_decode_median_ms":round(statistics.median(samples),3)}

def main():
    meta=json.load(urlopen(URL,timeout=60))
    source=Path(hf_hub_download("hub-google/FoodRadar",meta["path"],repo_type="dataset"))
    assert hashlib.sha256(source.read_bytes()).hexdigest()==meta["sha256"]
    with sqlite3.connect(source.as_uri()+"?mode=ro",uri=True) as db:
        original=list(db.execute("SELECT store,payload FROM shop_state ORDER BY store"))
    records=[(sid,DEC.decompress(payload)) for sid,payload in original]
    assert len(records)==meta["counts"]["stores"]
    report={"baseline_bytes":source.stat().st_size,"batch":meta["batch"],"target":10_000_000,"results":[]}
    # The scheduled runner rotates genuinely different parameter/ordering
    # experiments each ten-minute tick; the manual branch job runs a broad
    # baseline. Each candidate is round-trip checked against every source shop.
    phase = int(os.environ.get("FR_DB_LAB_PHASE", "-1"))
    strategies = ("original", "row_count", "header_similarity", "payload_size")
    if phase < 0:
        variants=[("original",m,s,19) for m in ("raw","objects") for s in (32,128,512)]
    else:
        slot=phase % 8
        if slot==0:
            variants=[("original",m,s,22) for m in ("raw","objects") for s in (16,64,256)]
        elif slot==1:
            variants=[("row_count",m,s,19) for m in ("raw","objects") for s in (32,128,512)]
        elif slot==2:
            variants=[("header_similarity",m,s,19) for m in ("raw","objects") for s in (32,128,512)]
        elif slot==3:
            variants=[("payload_size",m,s,19) for m in ("raw","objects") for s in (32,128,512)]
        elif slot==4:
            variants=[("original",m,s,15) for m in ("raw","objects") for s in (64,256,1024)]
        elif slot==5:
            variants=[("row_count",m,s,22) for m in ("raw","objects") for s in (64,256,1024)]
        elif slot==6:
            variants=[("header_similarity",m,s,22) for m in ("raw","objects") for s in (64,256,1024)]
        else:
            variants=[("payload_size",m,s,22) for m in ("raw","objects") for s in (64,256,1024)]
        # Two fresh candidates per 10-minute iteration instead of six
        # expensive full-DB repacks. The offset rotates over successive rounds.
        variants=variants[(phase//8)%3::3]
    report["phase"]=phase
    report["strategies"]=list(dict.fromkeys(v[0] for v in variants))
    def ordered(name):
        if name=="original":return records
        if name=="payload_size":
            return sorted(records,key=lambda x:(len(x[1]),x[0]))
        if name=="row_count":
            return sorted(records,key=lambda x:(len(UNPACK(x[1])[1]),x[0]))
        if name=="header_similarity":
            # Group header tokens; never rewrite any source record.
            def key(entry):
                header,rows=UNPACK(entry[1])
                return (repr(tuple(v for v in header if type(v) in (int,str))[:5]),len(rows),entry[0])
            return sorted(records,key=key)
        raise ValueError("Unknown ordering")
    with tempfile.TemporaryDirectory() as tmp:
        cache={}
        for strategy,mode,size,level in variants:
            if strategy not in cache:cache[strategy]=ordered(strategy)
            r=build(source,cache[strategy],size,level,mode,tmp)
            r["ordering"]=strategy
            report["results"].append(r)
            print("FR_DB_BLOCK_RESULT="+json.dumps(r),flush=True)
        report["best"]=min(report["results"],key=lambda x:x["bytes"])
    Path("fr-db-block-report.json").write_text(json.dumps(report,indent=2),encoding="utf-8")
    print("FR_DB_BLOCK_SUMMARY="+json.dumps({"baseline_bytes":report["baseline_bytes"],"best":report["best"],"target":report["target"]}),flush=True)
if __name__=="__main__":main()
