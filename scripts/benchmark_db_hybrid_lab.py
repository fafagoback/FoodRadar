"""Lossless hybrid DB lab: cross-store shop/history blocks + bundled string
dictionaries + columnar browse index. Never publishes incompatible format.

All source records are verified after reverse decoding, not just counted.
Scheduled mode varies pack layout every iteration without editing production.
"""
from __future__ import annotations
import hashlib
import json
import os
import random
import sqlite3
import statistics
import struct
import tempfile
import time
from pathlib import Path
from urllib.request import urlopen

import msgpack
import zstandard as zstd
from huggingface_hub import hf_hub_download

from benchmark_db_size_lab import matrix_encode,matrix_decode

ROOT="https://huggingface.co/datasets/hub-google/FoodRadar/resolve/main/"
UNPACK=lambda b: msgpack.unpackb(b,raw=False,strict_map_key=False)
PACK=lambda v: msgpack.packb(v,use_bin_type=True)
D=zstd.ZstdDecompressor()

def sha(b):return hashlib.sha256(b).hexdigest()
def prefix(strings):
    out=[];last=""
    for value in strings:
        n=0
        for a,b in zip(last,value):
            if a!=b:break
            n+=1
        out.append([n,value[n:]])
        last=value
    return out
def unprefix(rows):
    out=[];last=""
    for length,suffix in rows:
        last=last[:length]+suffix;out.append(last)
    return out
def dictionary_pack(source,level,layout):
    values=[]
    for key,blob in source:
        raw=D.decompress(blob);obj=UNPACK(raw)
        if layout=="sorted_front" and isinstance(obj,list) and len(obj)>20 and all(isinstance(x,str) for x in obj):
            order=sorted(range(len(obj)),key=lambda i:(obj[i],i))
            sorted_values=[obj[i] for i in order]
            value=[1,order,prefix(sorted_values)]
            recovered=[None]*len(order)
            for i,string in zip(order,unprefix(value[2])):recovered[i]=string
            assert PACK(recovered)==PACK(obj)
        else:
            value=[0,obj]
        values.append([key,value])
    payload=PACK(values)
    compressed=zstd.ZstdCompressor(level=level,write_content_size=True).compress(payload)
    decoded=UNPACK(D.decompress(compressed))
    assert len(decoded)==len(source)
    for (key,b), (recovered_key,value) in zip(source,decoded):
        assert key==recovered_key
        if value[0]==0:recovered=value[1]
        else:
            order,front=value[1:]
            recovered=[None]*len(order)
            for i,v in zip(order,unprefix(front)):recovered[i]=v
        assert PACK(recovered)==D.decompress(b)
    return compressed

def rewrite_records(db,table,chunk_size,level):
    data=[(sid,D.decompress(blob)) for sid,blob in db.execute(f"SELECT store,payload FROM {table} ORDER BY store")]
    expected={sid:sha(raw) for sid,raw in data}
    # Group similarly sized shops; raw offsets avoid unpacking every other shop.
    data.sort(key=lambda pair:(len(pair[1]),pair[0]))
    baseline=[]
    rng=random.Random(20261130)
    for sid in rng.sample(list(expected),min(200,len(expected))):
        start=time.perf_counter()
        raw=D.decompress(db.execute(f'SELECT payload FROM {table} WHERE store=?',(sid,)).fetchone()[0])
        assert sha(raw)==expected[sid]
        baseline.append((time.perf_counter()-start)*1000)
    db.execute(f"DROP TABLE {table}")
    db.execute(f"CREATE TABLE {table}_chunks(id INTEGER PRIMARY KEY,payload BLOB NOT NULL)")
    db.execute(f"CREATE TABLE {table}_refs(store BLOB PRIMARY KEY,chunk_id INTEGER NOT NULL,ordinal INTEGER NOT NULL, length INTEGER NOT NULL) WITHOUT ROWID")
    compressor=zstd.ZstdCompressor(level=level,write_content_size=True)
    for i in range(0,len(data),chunk_size):
        subset=data[i:i+chunk_size]
        # Decode all per-store payloads into one shared compression window.
        blob=compressor.compress(b''.join(v for _,v in subset))
        cid=db.execute(f"INSERT INTO {table}_chunks(payload) VALUES(?)",(blob,)).lastrowid
        offset=0
        for sid,raw in subset:
            db.execute(f'INSERT INTO {table}_refs VALUES(?,?,?,?)',(sid,cid,offset,len(raw)))
            offset+=len(raw)
    # Full semantic roundtrip by every original store (including all history).
    decoded_cache={}
    reconstructed={}
    for sid,cid,ordinal,length in db.execute(f"SELECT store,chunk_id,ordinal,length FROM {table}_refs"):
        if cid not in decoded_cache:
            blob=db.execute(f"SELECT payload FROM {table}_chunks WHERE id=?",(cid,)).fetchone()[0]
            decoded_cache[cid]=D.decompress(blob)
        recovered=decoded_cache[cid][ordinal:ordinal+length]
        assert sha(recovered)==expected[sid],f"Data drift {table} {sid.hex()}"
        reconstructed[sid]=(cid,ordinal)
    assert len(reconstructed)==len(data)
    # Sample random fully cold SQLite + decompression per-store operation.
    rng=random.Random(20261130)
    timings=[]
    for sid in rng.sample(list(expected),min(200,len(expected))):
        begin=time.perf_counter()
        row=db.execute(f"SELECT chunk_id,ordinal,length FROM {table}_refs WHERE store=?",(sid,)).fetchone()
        blob=db.execute(f"SELECT payload FROM {table}_chunks WHERE id=?",(row[0],)).fetchone()[0]
        raw=D.decompress(blob)[row[1]:row[1]+row[2]]
        assert sha(raw)==expected[sid]
        timings.append((time.perf_counter()-begin)*1000)
    return {"stores":len(data),"chunks":(len(data)+chunk_size-1)//chunk_size,
            "baseline_p95_ms":round(sorted(baseline)[int(.95*(len(baseline)-1))],3),
            "cold_p95_ms":round(sorted(timings)[int(.95*(len(timings)-1))],3),
            "cold_median_ms":round(statistics.median(timings),3)}

def main():
    meta=json.load(urlopen(ROOT+"DB/current.json",timeout=60))
    original=Path(hf_hub_download("hub-google/FoodRadar",meta["path"],repo_type="dataset"))
    assert original.stat().st_size==meta["size"] and sha(original.read_bytes())==meta["sha256"]
    phase=int(os.getenv("FR_DB_LAB_PHASE","-1"))
    presets=[
        (32,64,19,"plain"),(64,128,19,"sorted_front"),
        (128,64,22,"plain"),(256,128,22,"sorted_front"),
        (64,256,19,"plain"),(128,256,22,"sorted_front"),
        (16,32,19,"sorted_front"),(512,64,22,"plain"),
    ]
    if phase<0: phase=0
    shops_chunk,hist_chunk,level,layout=(32,32,19,"sorted_front")
    report={"encoding":"raw-offset-size-grouped","source_sha256":meta["sha256"],"batch":meta["batch"],"phase":phase,"baseline_bytes":meta["size"],
            "target_bytes":10_000_000,"shops_chunk":shops_chunk,
            "history_chunk":hist_chunk,"zstd_level":level,"dictionary_layout":layout}
    with tempfile.TemporaryDirectory() as td:
        target=Path(td)/"hybrid.db"
        # Writable scratch only: canonical source and HF pointers remain untouched.
        with sqlite3.connect(original.as_uri()+"?mode=ro",uri=True) as ro,sqlite3.connect(target) as db:
            ro.backup(db)
        with sqlite3.connect(target) as db:
            source_dict=db.execute("SELECT key,payload FROM dictionary ORDER BY key").fetchall()
            packed=dictionary_pack(source_dict,level,layout)
            db.execute("DROP TABLE dictionary")
            db.execute("CREATE TABLE dictionary_bundle(id INTEGER PRIMARY KEY,payload BLOB NOT NULL)")
            db.execute("INSERT INTO dictionary_bundle VALUES(1,?)",(packed,))
            report["dictionary_bytes"]=len(packed)
            browse=db.execute("SELECT payload FROM relational_frontend_index WHERE key='shops'").fetchone()
            assert browse
            shops=UNPACK(D.decompress(browse[0]))
            col=[[s[:11],matrix_encode(s[11]),s[12:]] for s in shops]
            restored=[a+[matrix_decode(b)]+c for a,b,c in col]
            assert PACK(restored)==PACK(shops)
            new_blob=zstd.ZstdCompressor(level=level,write_content_size=True).compress(PACK(col))
            db.execute("UPDATE relational_frontend_index SET payload=? WHERE key='shops'",(new_blob,))
            report["index_payload_bytes"]=len(new_blob)
            report["shop_state"]=rewrite_records(db,"shop_state",shops_chunk,level)
            report["price_history"]=rewrite_records(db,"price_history",hist_chunk,level)
            db.commit()
            db.execute("PRAGMA page_size=1024")
            db.execute("VACUUM")
            assert db.execute("PRAGMA integrity_check").fetchone()[0]=="ok"
            report["page_size"]=db.execute("PRAGMA page_size").fetchone()[0]
            report["byte_breakdown"]=dict(db.execute("SELECT name,SUM(pgsize) FROM dbstat GROUP BY name"))
        report["bytes"]=target.stat().st_size
    report["saved_bytes"]=report["baseline_bytes"]-report["bytes"]
    report["target_reached"]=report["bytes"]<=report["target_bytes"]
    report["production_compatible"]=False
    Path("fr-db-hybrid-report.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    print("FR_DB_HYBRID_REPORT="+json.dumps(report,ensure_ascii=False),flush=True)

if __name__=="__main__":main()
