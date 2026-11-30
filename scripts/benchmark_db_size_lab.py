"""Read-only, lossless FR storage experiment on the real production DB.
Never writes HF or production. Experimental encodings are not serving-compatible.
"""
import hashlib, json, sqlite3, tempfile, time, shutil
from pathlib import Path
from urllib.request import urlopen
from collections import Counter
import msgpack, zstandard as zstd
from huggingface_hub import hf_hub_download
ROOT="https://huggingface.co/datasets/hub-google/FoodRadar/resolve/main/"
D=zstd.ZstdDecompressor()
C=zstd.ZstdCompressor(level=19,write_content_size=True)
C22=zstd.ZstdCompressor(level=22,write_content_size=True)
def pack(x):return msgpack.packb(x,use_bin_type=True)
def unpack(x):return msgpack.unpackb(x,raw=False,strict_map_key=False)
def wire(x):return C.compress(pack(x))
def pages(db):
    return dict(db.execute("SELECT name,SUM(pgsize) FROM dbstat GROUP BY name"))
def col_encode(values):
    if not values:return [0,[]]
    if all(pack(v)==pack(values[0]) for v in values):return [1,values[0]]
    options=[[0,values]]
    if all(type(x) is int for x in values):
        options.append([2,[values[0]]+[b-a for a,b in zip(values,values[1:])]])
        if all(0<=v<=1 for v in values):
            bits=bytearray((len(values)+7)//8)
            for i,v in enumerate(values):bits[i//8]|=v<<(i%8)
            options.append([3,bytes(bits)])
    # Sparse exceptions to the most frequent exact wire value.
    counts=Counter(pack(v) for v in values)
    key,n=counts.most_common(1)[0]
    if n>len(values)//2:
        options.append([4,[unpack(key),[[i,v] for i,v in enumerate(values) if pack(v)!=key]]])
    return min(options,key=lambda x:len(pack(x)))
def col_decode(c,n):
    typ,v=c
    if typ==0:return v
    if typ==1:return [v]*n
    if typ==2:
        out=[]
        for d in v:out.append(d+(out[-1] if out else 0))
        return out
    if typ==3:return [(v[i//8]>>(i%8))&1 for i in range(n)]
    if typ==4:
        a=[v[0]]*n
        for i,x in v[1]:a[i]=x
        return a
    raise ValueError("bad column")
def matrix_encode(rows):
    # Mixed legacy/template widths are preserved using separate row groups.
    groups={}
    for i,row in enumerate(rows):
        groups.setdefault(len(row),[]).append((i,row))
    return [len(rows),[[[i for i,r in group],[col_encode(list(c)) for c in zip(*(r for i,r in group))]] for group in groups.values()]]
def matrix_decode(obj):
    n,groups=obj; rows=[None]*n
    for indices,cols in groups:
        vec=[col_decode(c,len(indices)) for c in cols]
        for i,row in zip(indices,zip(*vec)):rows[i]=list(row)
    return rows
def front_encode(strings):
    # Preserve order and exact strings; compress common prefix of adjacent strings.
    last="";out=[]
    for s in strings:
        if not isinstance(s,str):return None
        n=0
        for a,b in zip(last,s):
            if a!=b:break
            n+=1
        out.append([n,s[n:]]);last=s
    return out
def front_decode(rows):
    last="";out=[]
    for n,s in rows:last=last[:n]+s;out.append(last)
    return out
def transform(table,key,blob):
    raw=D.decompress(blob);obj=unpack(raw)
    # baseline candidate stays standard frame
    choices=[(len(blob),blob,"original"),(len(b:=C22.compress(raw)),b,"zstd22")]
    def consider(tag,val,decoded):
        if pack(decoded)!=pack(obj):raise ValueError(f"roundtrip {table}/{tag}")
        b=wire([tag,val])
        choices.append((len(b),b,tag))
    if table=="shop_state":
        header,rows=obj
        mat=matrix_encode(rows)
        consider("columns",[header,mat],[header,matrix_decode(mat)])
    elif table=="relational_frontend_index" and key=="shops":
        value=[[s[:11],matrix_encode(s[11]),s[12:]] for s in obj]
        decoded=[a+[matrix_decode(b)]+c for a,b,c in value]
        consider("browse_columns",value,decoded)
    elif table=="dictionary" and isinstance(obj,list) and obj and all(isinstance(s,str) for s in obj):
        f=front_encode(obj)
        consider("front_strings",f,front_decode(f))
    return min(choices,key=lambda x:x[0]),len(raw)
def main():
    meta=json.load(urlopen(ROOT+"DB/current.json",timeout=60))
    source=Path(hf_hub_download("hub-google/FoodRadar",meta["path"],repo_type="dataset"))
    assert hashlib.sha256(source.read_bytes()).hexdigest()==meta["sha256"]
    assert source.stat().st_size==meta["size"]
    report={"batch":meta["batch"],"baseline_bytes":meta["size"],"target_bytes":10_000_000,"counts":meta["counts"],"candidates":[]}
    with sqlite3.connect(source.as_uri()+"?mode=ro",uri=True) as db:report["baseline_pages"]=pages(db)
    print("FR_DB_SIZE_BASELINE="+json.dumps(report),flush=True)
    with tempfile.TemporaryDirectory() as td:
        target=Path(td)/"candidate.db";shutil.copyfile(source,target)
        counts=Counter();savings=Counter();rawbytes=Counter()
        with sqlite3.connect(target) as db:
            for table,key in [("dictionary","key"),("shop_state","store"),("price_history","store"),("relational_frontend_index","key")]:
                for k,blob in db.execute(f"SELECT {key},payload FROM {table}").fetchall():
                    (n,b,tag),raw=transform(table,k,blob)
                    counts[table+":"+tag]+=1;savings[table]+=len(blob)-n;rawbytes[table]+=raw
                    if b!=blob:db.execute(f"UPDATE {table} SET payload=? WHERE {key}=?",(b,k))
                db.commit()
                print("FR_DB_SIZE_TABLE="+json.dumps({"table":table,"payload_saved":savings[table],"methods":dict(counts)}),flush=True)
            for size in (1024,2048,4096):
                start=time.monotonic()
                db.execute("PRAGMA page_size="+str(size));db.execute("VACUUM")
                assert db.execute("PRAGMA integrity_check").fetchone()[0]=="ok"
                r={"page_size":size,"bytes":target.stat().st_size,"tables":pages(db),"vacuum_seconds":round(time.monotonic()-start,3)}
                report["candidates"].append(r);print("FR_DB_SIZE_CANDIDATE="+json.dumps(r),flush=True)
        report["payload_saved"]=dict(savings);report["methods"]=dict(counts)
        report["best_bytes"]=min(r["bytes"] for r in report["candidates"])
        report["target_reached"]=report["best_bytes"]<=report["target_bytes"]
        report["production_compatible"]=False
    Path("fr-db-size-report.json").write_text(json.dumps(report,indent=2))
    print("FR_DB_SIZE_REPORT="+json.dumps(report),flush=True)
if __name__=="__main__":main()
