"""FR/FRT Workflow 01 / DB16: reuse worker retention and build one serving DB.

No per-run compression experiments or arbitrary capacity target.
"""
from __future__ import annotations
import argparse
import json
import os
import sys
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"src/fr_db"),str(ROOT/"scripts")]
from compact_direct import open_collection
from state_pack import read_index
from hf_index import digest
from price_retention import retention_cutoff
from datetime import datetime
import shutil
from build_serving_db import build_serving_db
from fr_db.serving_release import validate_serving, serving_format


def prepare(working_db, plan, directory):
    working_db, directory = Path(working_db), Path(directory)
    if not working_db.is_file():
        raise FileNotFoundError(working_db)
    if directory.exists() and any(directory.iterdir()):
        raise FileExistsError("Refusing to overwrite a prior release candidate")
    directory.mkdir(parents=True, exist_ok=True)
    serving=directory/"relational-release.db"
    raw_bytes=working_db.stat().st_size
    state_dir=directory/"state"
    state_dir.mkdir(exist_ok=True)
    report=json.loads((working_db.parent/"report.json").read_text())
    for name in ("stores.pack.zst","stores.index.json.zst"):
        src=working_db.parent/"state"/name
        dst=state_dir/name
        try:os.replace(src,dst)
        except OSError:shutil.copyfile(src,dst)
    packed_index=read_index((state_dir/"stores.index.json.zst").read_bytes())
    state=open_collection([working_db])
    try:
        if state.meta.get("latest_batch")!=plan["batch_id"] or state.meta.get("price_history_cutoff")!=retention_cutoff(datetime.fromisoformat(plan["retention_at"])):
            raise ValueError("Worker retention/provenance mismatch")
        if set(packed_index)!=set(state.ids()):
            raise ValueError("State frame roster differs from merged SQLite")
        packed={"stores":len(packed_index),"metadata":state.metadata(),"batches":state.batch_rows(),
                "pack_bytes":(state_dir/"stores.pack.zst").stat().st_size,
                "index_bytes":(state_dir/"stores.index.json.zst").stat().st_size}
        expire_count=report.get("retired_observations",0)
        lifecycle={key:value for key,value in report.items() if key.startswith("removed_")}
        fmt=serving_format()
        if fmt=="v10":
            from fr_db.serving_delivery import delivery_for_plan
            roster=delivery_for_plan(plan)
            compressed=build_serving_db(state,serving,serving_format=fmt,
                           delivery_roster=roster,delivery_identity=roster["source"])
        else:
            compressed=build_serving_db(state,serving)
    finally:
        state.close()
    verified=validate_serving(serving)
    if int(verified["counts"]["stores"])!=int(packed["stores"]):
        raise ValueError("Gemini output changed verified store identity count")
    batch=plan["batch_id"]
    prefix=f"State/versions/{batch}/{plan['source_run_id']}"
    receipt={
        "format":"frt-incremental-state-v1",
        "batch_id":batch,
        "source_run_id":plan["source_run_id"],
        "metadata":packed["metadata"],"batches":packed["batches"],
        "state":{
            "pack":{"path":prefix+"/stores.pack.zst",
                    "sha256":digest(state_dir/"stores.pack.zst"),
                    "bytes":(state_dir/"stores.pack.zst").stat().st_size},
            "index":{"path":prefix+"/stores.index.json.zst",
                     "sha256":digest(state_dir/"stores.index.json.zst"),
                     "bytes":(state_dir/"stores.index.json.zst").stat().st_size},
        },
        "db":{"batch":verified["batch"],"sha256":verified["sha256"],
              "path":verified["path"],"size":verified["size"]},
        "retention_days":60,
        "retired_price_observations":expire_count,
        "retired_entities":lifecycle,
        "source_batches":plan["selected_batches"],
    }
    (state_dir/"receipt.json").write_text(json.dumps(receipt,ensure_ascii=False,indent=2),encoding="utf-8")
    report={
        "batch":batch,"source_run_id":plan["source_run_id"],
        "working_sqlite_before_retention_bytes":raw_bytes,
        "working_sqlite_after_retention_bytes":working_db.stat().st_size,
        "gemini_sqlite_bytes":serving.stat().st_size,
        "gemini_sha256":verified["sha256"],"gemini_report":compressed,
        "store_count":packed["stores"],
        "retired_observations":expire_count,"retired_entities":lifecycle,
        "state_pack_bytes":packed["pack_bytes"],"state_index_bytes":packed["index_bytes"],
    }
    (directory/"report.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    print("FRT_03_LOSSLESS_GEMINI_PREPARED="+json.dumps(report,ensure_ascii=False),flush=True)
    return report


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--working-db",type=Path,required=True)
    parser.add_argument("--plan",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    a=parser.parse_args()
    prepare(a.working_db,json.loads(a.plan.read_text(encoding="utf-8")),a.output)
