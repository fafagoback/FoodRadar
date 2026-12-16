"""Serving-only format switch. FR remains V9; V10 is an explicit FRT setting."""
import hashlib
import json
import re
import sqlite3
from pathlib import Path
from urllib.request import Request,urlopen

ROOT=Path(__file__).resolve().parents[2]
V9="foodradar-relational-overlay-v9"
V10="foodradar-relational-overlay-v10"

def serving_format():
    cfg=json.loads((ROOT/"config.json").read_text())
    fmt=cfg.get("serving_format","v9")
    if fmt not in ("v9","v10") or (fmt=="v10" and (cfg.get("project")!="frt" or cfg["hf_repo_id"].lower()!="hub-google/foodradar-tw")):
        raise ValueError("Invalid serving format for project")
    return fmt

def validate_serving(path):
    if serving_format()=="v9":
        from publish_relational_overlay_v9 import validate
        return validate(path)
    from compact_web_v10 import validate_candidate
    p=Path(path).resolve()
    with sqlite3.connect(p.as_uri()+"?mode=ro",uri=True) as db:
        meta={k:json.loads(v) for k,v in db.execute("SELECT key,value FROM relational_meta")}
        if meta["format"]!=V10 or meta.get("inventory_source")!="compact-web-v10-candidate":
            raise ValueError("Invalid V10 schema")
        counts=meta["counts"]
        if set(r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")) != {
            "relational_meta","relational_stores","relational_prices","relational_frontend_index",
            "dictionary","uuid_chunks","shop_chunks","history_chunks"}:
            raise ValueError("Unexpected serving table inventory")
        if list(db.execute("PRAGMA foreign_key_check")):
            raise ValueError("V10 relational references invalid")
        validate_candidate(db,meta)
        for table,key in (("relational_stores","stores"),("relational_prices","prices"),("uuid_chunks","uuid_chunks"),("shop_chunks","shop_chunks"),("history_chunks","history_chunks")):
            if db.execute("SELECT COUNT(*) FROM "+table).fetchone()[0]!=counts[key]:
                raise ValueError("V10 table count mismatch "+table)
        page=db.execute("PRAGMA page_size").fetchone()[0]
        if page not in (1024,2048,4096,8192):
            raise ValueError("Unsupported SQLite page size")
    batch=meta["batch"]
    if not re.fullmatch(r"\d{14}",batch):
        raise ValueError("Invalid serving batch")
    with p.open("rb") as stream:
        sha=hashlib.file_digest(stream,"sha256").hexdigest()
    return {"format":V10,"schema_version":10,"batch":batch,"page_size":page,
            "path":f"DB/previews/{batch}/{sha[:16]}/catalog.db","size":p.stat().st_size,
            "sha256":sha,"counts":counts}

def permitted_transition(current,next_db):
    if str(current.get("batch",""))>next_db["batch"]:
        return False
    if current.get("format")==next_db["format"]:
        return True
    return current.get("format")==V9 and next_db["format"]==V10 and serving_format()=="v10"

def require_v10_readers(meta):
    """One-time schema migration gate, not a performance/browser test.

    Do not switch the live pointer until both already-deployed static sites
    advertise and actually include the backward-compatible V10 reader.
    """
    for origin in ("https://fafagoback.github.io/FoodRadar-TW/","https://discount.monsterport.com/"):
        def get(name):
            with urlopen(Request(origin+name,headers={"Cache-Control":"no-cache"}),timeout=30) as res:
                return res.read().decode()
        version=json.loads(get("version.json"))
        if not {V9,V10}.issubset(version.get("reader_formats",[])):
            raise RuntimeError("Deploy compatible reader before V10 migration: "+origin)
        for path,marker in (("sqlite-storage.js",V10),("catalog-v10-client.js","catalog-v10-worker.js"),("catalog-v10-engine.js","delivery_points")):
            if marker not in get(path):
                raise RuntimeError("Deployed reader incomplete: "+origin+path)
