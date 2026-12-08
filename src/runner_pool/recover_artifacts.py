"""Recover already uploaded, independently verified whole-store results.
Only invoked before a replacement coordinator admits workers. No SB reads/writes.
"""
import hashlib,io,json,os,re,subprocess,tempfile
from contextlib import nullcontext
from pathlib import Path
import zstandard as zstd

def digest(data):return hashlib.sha256(data).hexdigest()
def crawl_rows(archive,names,pool,artifact,wanted,state,root):
    from stream_ingest import read_worker
    from raw_archive import FramedRawWriter
    manifest=json.loads(archive.read("batch.json"));records=manifest.get("records") or {}
    if not wanted.intersection(records):return []
    if not isinstance(manifest.get("owner"),str) or not manifest["owner"]:raise ValueError("Missing crawl owner")
    with FramedRawWriter(root/"verified.frames.zst") as writer:
        worker,stores,_=read_worker(archive,names,state,artifact,None,writer,root/"reports")
        writer.finalize()
    return [{"sid":s["store_uuid"],"worker":worker+1,"owner":manifest["owner"],"token":records[s["store_uuid"]],
             "result":{"artifact_id":int(artifact["id"]),"batch_name":artifact["name"]}}
            for s in stores if s["store_uuid"] in wanted]

def db_rows(archive,names,pool,artifact,wanted,plan):
    from datetime import datetime
    import sys
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"fr_db"))
    from price_retention import retention_cutoff
    name=artifact["name"];meta=json.loads(archive.read("finalize.json"))
    required={"finalize.json","stores.jsonl.zst","state.frames.zst"}
    if names not in (required,required|{"serving.frames.zst"}) or meta.get("artifact")!=name or meta.get("source_run_id")!=pool.run or meta.get("failed"):
        raise ValueError("Invalid recovered DB artifact")
    match=re.fullmatch(r"frt-db-output-"+re.escape(pool.run)+r"-(\d{2})-r"+re.escape(os.environ["GITHUB_RUN_ID"])+r"-a\d+-w\d+(?:-g\d+)?-b\d+",name)
    if not match or meta.get("worker")!=int(match[1]) or not 1<=int(match[1])<=15:raise ValueError("Wrong DB worker identity")
    rows=meta["stores"];records={r["store_uuid"]:r for r in rows}
    if len(records)!=len(rows) or not set(records)<=set(plan["weights"]):raise ValueError("Invalid DB artifact store roster")
    if not wanted.intersection(records):return []
    for r in rows:
        if not re.fullmatch(r"[a-f0-9]{32}",r.get("token","")) or not re.fullmatch(r"[a-f0-9]{64}",r.get("sha256","")):raise ValueError("Invalid DB receipt")
    cutoff=retention_cutoff(datetime.fromisoformat(plan["retention_at"]))
    seen=set();offset=0;serving_offset=0
    with archive.open("stores.jsonl.zst") as compressed,archive.open("state.frames.zst") as frames, (archive.open("serving.frames.zst") if "serving.frames.zst" in names else nullcontext(None)) as serving:
        with zstd.ZstdDecompressor().stream_reader(compressed) as reader:
            for line in io.BufferedReader(reader):
                record=json.loads(line);sid=record["store_uuid"]
                if sid in seen or sid not in records or digest(line)!=records[sid]["sha256"]:raise ValueError("DB record digest mismatch")
                if record.get("retention",{}).get("cutoff")!=cutoff or not set(record.get("counts",{}))<=set(plan["selected_batches"]) or "frame" not in record:
                    raise ValueError("DB record plan mismatch")
                if record["frame"]:
                    start,size,sha,compressed_sha=record["frame"]
                    if start!=offset or size<=0:raise ValueError("Invalid DB frame range")
                    data=frames.read(size);offset+=size
                    if len(data)!=size or digest(data)!=compressed_sha:raise ValueError("DB compressed frame mismatch")
                    with zstd.ZstdDecompressor().stream_reader(io.BytesIO(data)) as stream:raw=stream.read()
                    if digest(raw)!=sha:raise ValueError("DB State frame SHA mismatch")
                    state=json.loads(raw);shop=state["shop"]
                    if state["store_uuid"]!=sid or shop[0]["store_uuid"]!=sid or any(p["store_uuid"]!=sid for p in shop[1]) or any(str(q[1])!=sid for q in shop[2]):
                        raise ValueError("Cross-store DB recovery")
                if record.get("serving") is not None:
                    start,size,sha=record["serving"]
                    if serving is None or not record["frame"] or start!=serving_offset or size<=0:raise ValueError("Invalid DB serving frame range")
                    data=serving.read(size);serving_offset+=size
                    if len(data)!=size or digest(data)!=sha:raise ValueError("DB serving frame checksum mismatch")
                seen.add(sid)
        if frames.read(1):raise ValueError("Unreferenced DB frame bytes")
        if serving is not None and serving.read(1):raise ValueError("Unreferenced DB serving frame bytes")
    if seen!=set(records):raise ValueError("Missing DB record")
    return [{"sid":sid,"worker":int(match[1]),"token":r["token"],"result":{"artifact":name,"sha256":r["sha256"]}}
            for sid,r in records.items() if sid in wanted]

def reconcile(pool):
    from stream_ingest import GitHubSource
    wanted={r[0] for r in pool.db.execute("SELECT sid FROM tasks WHERE status IN ('pending','retry','running','local_done')")}
    if not wanted:return 0
    repo=os.environ["GITHUB_REPOSITORY"];actual=os.environ["GITHUB_RUN_ID"]
    # For an explicit historical crawl resume, the immutable artifacts live
    # in the source run rather than the current ingest-only run.
    source=pool.run if pool.phase=="crawl" else actual
    gh=GitHubSource(repo,os.environ["GH_TOKEN"]);recovered=0
    with tempfile.TemporaryDirectory(prefix="fr-pool-recovery-") as tmp:
        root=Path(tmp);plan=None;state=None
        if pool.phase=="crawl":
            first=pool.db.execute("SELECT payload FROM tasks LIMIT 1").fetchone()
            if first is None:raise ValueError("Missing crawl roster")
            identity=json.loads(first[0])
            state={"run_id":pool.run,"source_sha":identity["source_sha"],"epoch":identity["epoch"]}
            prefix="fr-worker-"+state["epoch"]+"-"
        else:
            subprocess.run(["gh","run","download",actual,"--repo",repo,"-n","frt-db-seeded-plan","-D",tmp],check=True,timeout=180)
            plan=json.loads((root/"frt-db-plan.json").read_text())
            if str(plan.get("source_run_id"))!=pool.run or int(plan.get("pool_attempt",0))!=pool.attempt or set(plan["weights"])!={r[0] for r in pool.db.execute("SELECT sid FROM tasks")}:
                raise ValueError("DB recovery plan differs from snapshot")
            prefix="frt-db-output-"+pool.run+"-"
        rows=gh.pages("/actions/runs/"+source+"/artifacts","artifacts")
        candidates=sorted((a for a in rows if not a["expired"] and a["name"].startswith(prefix)),key=lambda a:(a.get("created_at",""),a["id"]),reverse=True)
        for a in candidates:
            if not wanted:break
            try:
                with tempfile.TemporaryDirectory(dir=tmp) as unit:
                    with gh.zip(a,Path(unit)) as (archive,names):
                        verified=crawl_rows(archive,names,pool,a,wanted,state,Path(unit)) if pool.phase=="crawl" else db_rows(archive,names,pool,a,wanted,plan)
                    n=pool.recover_verified(verified)
                    wanted.difference_update(r["sid"] for r in verified)
                    recovered+=n
            except (ValueError,KeyError,TypeError,zstd.ZstdError) as exc:
                # Invalid artifact evidence must not become an accepted result.
                print("RUNNER_RECOVERY_REJECTED="+json.dumps({"artifact":a["name"],"error":str(exc)[:200]}),flush=True)
    print("RUNNER_ARTIFACT_RECOVERY="+json.dumps({"phase":pool.phase,"recovered":recovered,"remaining":len(wanted)}),flush=True)
    return recovered
