"""Publish verified immutable SQLite; only 01 activates production. No UE or Pages operations."""
from __future__ import annotations
import argparse,contextlib,hashlib,json,os,sqlite3,sys,tempfile
import msgpack,zstandard as zstd
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from compact_web_v2 import INVENTORY_SOURCE,validate_compact_web_v2

REPO=json.loads((Path(__file__).resolve().parents[1]/"config.json").read_text(encoding="utf-8"))["hf_repo_id"]
POINTER="DB/preview.json"

def digest(path):
    h=hashlib.sha256()
    with Path(path).open("rb") as fp:
        for chunk in iter(lambda:fp.read(1024*1024),b""):h.update(chunk)
    return h.hexdigest()

def validate(path):
    p=Path(path).resolve()
    if not p.is_file() or p.stat().st_size==0:raise ValueError("Missing candidate DB")
    with contextlib.closing(sqlite3.connect(p.as_uri()+"?mode=ro",uri=True)) as db:
        data={k:json.loads(v) for k,v in db.execute(
             "SELECT key,value FROM relational_meta")}
        if data.get("format")!="foodradar-relational-overlay-v9":
            raise ValueError("Invalid overlay schema")
        if db.execute("PRAGMA integrity_check").fetchone()[0]!="ok":
            raise ValueError("Corrupted SQLite")
        if list(db.execute("PRAGMA foreign_key_check")):
            raise ValueError("Invalid relational links")
        counts=data.get("counts",{})
        for table,label in [("relational_stores","stores"),
                            ("relational_prices","prices")]:
            if db.execute("SELECT COUNT(*) FROM "+table).fetchone()[0]!=counts.get(label):
                raise ValueError("SQLite inventory mismatch: "+table)
        physical=data.get("inventory_materialized",True)
        if physical:
            for table,label in [("relational_products","definitions"),
                                ("relational_store_products","links")]:
                if db.execute("SELECT COUNT(*) FROM "+table).fetchone()[0]!=counts.get(label):
                    raise ValueError("SQLite SQL materialization mismatch: "+table)
            if db.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]!=counts["stores"]:
                raise ValueError("Original compressed history was lost")
            if db.execute("SELECT COUNT(*) FROM shop_state").fetchone()[0]!=counts["stores"]:
                raise ValueError("Original compressed store records were lost")
        elif data.get("inventory_source")==INVENTORY_SOURCE:
            validate_compact_web_v2(db,data)
        else:
            for table in ("relational_products","relational_store_products"):
                if db.execute("SELECT COUNT(*) FROM sqlite_master WHERE name=?",(table,)).fetchone()[0]:
                    raise ValueError("Duplicated physical product table: "+table)
            rows=db.execute("SELECT payload FROM relational_frontend_index WHERE key='shops'").fetchall()
            if len(rows)!=1:
                raise ValueError("No canonical compressed product inventory")
            shops=msgpack.unpackb(zstd.ZstdDecompressor().decompress(rows[0][0]),raw=False)
            if len(shops)!=counts.get("stores") or sum(len(s[11]) for s in shops)!=counts.get("links"):
                raise ValueError("Compressed SQL product inventory count mismatch")
            prices={row[0] for row in db.execute("SELECT id FROM relational_prices")}
            store_ids={row[0] for row in db.execute("SELECT id FROM relational_stores")}
            if {int(s[0]) for s in shops}!=store_ids:
                raise ValueError("Compressed product store IDs differ from SQL stores")
            for s in shops:
                if len({int(p[0]) for p in s[11]})!=len(s[11]):
                    raise ValueError("Duplicated product ordinal in compressed inventory")
                if any(int(p[3]) not in prices for p in s[11]):
                    raise ValueError("Missing SQL price referenced by product")
            if db.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]!=counts["stores"]:
                raise ValueError("Original compressed history was lost")
            if db.execute("SELECT COUNT(*) FROM shop_state").fetchone()[0]!=counts["stores"]:
                raise ValueError("Original compressed store records were lost")
        page_size=db.execute("PRAGMA page_size").fetchone()[0]
        if page_size not in (1024,2048,4096,8192):
            raise ValueError("Unexpected SQLite page size")
    batch=data["batch"]
    if not(isinstance(batch,str) and batch.isdigit() and len(batch)==14):
        raise ValueError("Unsafe batch name")
    sha=digest(p)
    return {"format":"foodradar-relational-overlay-v9",
            "batch":batch,"schema_version":9,"page_size":page_size,
            "path":f"DB/previews/{batch}/{sha[:16]}/catalog.db",
            "size":p.stat().st_size,"sha256":sha,
            "counts":counts}

def verify_public_range(meta):
    import requests,time
    url="https://huggingface.co/datasets/"+REPO+"/resolve/main/"+meta["path"]
    for attempt in range(5):
        try:
            with requests.get(url,headers={"Range":"bytes=0-1023","Origin":"https://fafagoback.github.io"},
                              stream=True,timeout=(10,30)) as r:
                if r.status_code!=206 or r.headers.get("Content-Range")!="bytes 0-1023/"+str(meta["size"]):
                    raise ValueError("Public SQLite Range mismatch")
                if r.headers.get("Access-Control-Allow-Origin") not in ("*","https://fafagoback.github.io"):
                    raise ValueError("Public SQLite CORS mismatch")
                exposed={v.strip().lower() for v in r.headers.get("Access-Control-Expose-Headers","").split(",")}
                if not ({"content-range","*"} & exposed):
                    raise ValueError("Content-Range is not exposed to browsers")
                block=r.raw.read(1024)
                if len(block)!=1024 or not block.startswith(b"SQLite format 3\x00"):
                    raise ValueError("SQLite public header mismatch")
                if int.from_bytes(block[16:18],"big")!=meta["page_size"]:
                    raise ValueError("SQLite public page size mismatch")
                print("FR_PUBLIC_SQLITE_RANGE_OK="+meta["batch"],flush=True)
                return
        except (requests.RequestException,ValueError) as error:
            if attempt==4:raise
            print("Waiting for public DB:",str(error),flush=True)
            time.sleep(2**attempt)

def publish(path,api,meta,*,activate=False):
    from huggingface_hub import CommitOperationAdd
    if api.repo_info(repo_id=REPO,repo_type="dataset").private:
        raise ValueError("HF dataset must be public for direct website reads")
    info=list(api.get_paths_info(REPO,[meta["path"]],repo_type="dataset"))
    if info:
        if info[0].size!=meta["size"]:
            raise ValueError("Previously uploaded preview has a different size")
    else:
        api.create_commit(repo_id=REPO,repo_type="dataset",
            operations=[CommitOperationAdd(
                path_in_repo=meta["path"],path_or_fileobj=str(path))],
            commit_message="Stage FR verified relational SQLite v9 preview")
    info=list(api.get_paths_info(REPO,[meta["path"]],repo_type="dataset"))
    if len(info)!=1 or info[0].size!=meta["size"]:
        raise ValueError("Remote DB size verification failed")
    if activate:
        verify_public_range(meta)
    with tempfile.TemporaryDirectory() as temp:
        pointer=Path(temp)/"preview.json"
        pointer.write_text(json.dumps(meta,ensure_ascii=False,sort_keys=True,indent=2),encoding="utf-8")
        if activate:
            from huggingface_hub import hf_hub_download
            revision=api.repo_info(repo_id=REPO,repo_type="dataset",revision="main").sha
            if api.file_exists(REPO,"DB/current.json",repo_type="dataset",revision=revision):
                previous=json.loads(Path(hf_hub_download(REPO,"DB/current.json",repo_type="dataset",
                    revision=revision,token=api.token)).read_text(encoding="utf-8"))
                if previous.get("format")!=meta["format"] or str(previous.get("batch",""))>meta["batch"]:
                    raise ValueError("Refuse incompatible DB or batch downgrade")
                if previous==meta:
                    print("FR_SQLITE_ALREADY_CURRENT="+meta["batch"],flush=True)
                    return meta
            api.create_commit(repo_id=REPO,repo_type="dataset",revision="main",parent_commit=revision,
                operations=[CommitOperationAdd(path_in_repo=name,path_or_fileobj=str(pointer))
                    for name in (POINTER,"DB/current.json")],
                commit_message="Activate verified FoodRadar SQLite from Workflow 01")
        else:
            api.create_commit(repo_id=REPO,repo_type="dataset",
                operations=[CommitOperationAdd(path_in_repo=POINTER,path_or_fileobj=str(pointer))],
                commit_message="Point FR SQLite preview to verified immutable batch")
    return meta

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--file",required=True)
    p.add_argument("--publish",action="store_true")
    p.add_argument("--activate",action="store_true")
    p.add_argument("--expected-batch")
    p.add_argument("--report")
    args=p.parse_args()
    if args.activate and (args.publish or not args.expected_batch):
        p.error("--activate requires --expected-batch and excludes --publish")
    result=validate(args.file)
    if args.expected_batch and result["batch"]!=args.expected_batch:
        raise ValueError("Final SQLite batch differs from Workflow 01")
    if result["counts"].get("stores",0)<=0 or result["counts"].get("links",0)<=0:
        raise ValueError("Empty serving SQLite")
    if args.publish or args.activate:
        from huggingface_hub import HfApi
        result=publish(args.file,HfApi(token=os.environ["HF_TOKEN"]),result,activate=args.activate)
    label=("FR_SQLITE_PRODUCTION_POINTER=" if args.activate else
           "FR_SQLITE_PREVIEW_PUBLISHED=" if args.publish else "FR_SQLITE_PREVIEW_DRY_RUN=")
    if args.report:
        Path(args.report).write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding="utf-8")
    print(label+json.dumps(result,ensure_ascii=False),flush=True)
