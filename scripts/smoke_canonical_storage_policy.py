"""Prove the future Stage 17 storage policy on a COPY of real HF State."""
import hashlib,json,shutil,sys,tempfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from compact_direct import CompactStore
from compact_repack import digest
from storage_policy import optimize_part
folder=ROOT/"data/state-checkpoint"
meta=json.loads((folder/"manifest.json").read_text())
parts=meta.get("parts") or [{"path":"serving.compact.db","sha256":meta["compact_sha256"]}]
results=[]
for item in parts:
    source=folder/item["path"]
    sha=hashlib.sha256(source.read_bytes()).hexdigest()
    if sha!=item["sha256"]:raise RuntimeError("Source HF State SHA differs")
    with tempfile.TemporaryDirectory(prefix="fr-policy-smoke-") as tmp:
        dest=Path(tmp)/"copy.db"
        shutil.copyfile(source,dest)
        part=CompactStore(dest)
        try:
            before=digest(dest)
            result=optimize_part(part)
            if digest(dest)!=before:raise RuntimeError("New policy changed price or product evidence")
            if result["accepted"] and not result["saved_bytes"]>0:
                raise RuntimeError("Non-improving physical candidate published")
            results.append(result)
        finally:
            part.close()
    if hashlib.sha256(source.read_bytes()).hexdigest()!=sha:
        raise RuntimeError("Source HF State mutated during physical test")
print("FR_CANONICAL_POLICY_SMOKE="+json.dumps({"batch":meta["batch_id"],
    "source_bytes":sum(x["before_bytes"] for x in results),
    "saved_bytes":sum(x["saved_bytes"] for x in results),
    "all_exact":True,"results":results}),flush=True)
