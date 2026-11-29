"""Read-only comparison of canonical cross-store product templates.

Runs on the real HF State restored by Pages. No crawl, HF uploads or state
mutation. Tests exact decoded record identity, on-disk bytes and random-read
performance before authorizing any change to the recurring Stage 17 policy.
"""
from __future__ import annotations
import hashlib,json,sys,tempfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from compact_repack import build,benchmark,digest

def run(root=ROOT):
    base=Path(root)/"data"/"state-checkpoint"
    manifest=json.loads((base/"manifest.json").read_text())
    parts=manifest.get("parts") or [{"path":"serving.compact.db",
             "sha256":manifest["compact_sha256"]}]
    summary=[]
    for part in parts:
        source=base/part["path"]
        exact_bytes=source.read_bytes()
        if hashlib.sha256(exact_bytes).hexdigest()!=part["sha256"]:
            raise ValueError("HF State part hash mismatch")
        original=digest(source)
        baseline=benchmark(source,repeats=3)
        with tempfile.TemporaryDirectory(prefix="fr-storage-study-") as folder:
            samples=[]
            for name,share,min_shops in (("baseline-repacked",False,2),
                                         ("cross-store-2",True,2),
                                         ("cross-store-8",True,8)):
                candidate=Path(folder)/(name+".db")
                info=build(source,candidate,1024,levels=(12,16),
                           share=share,min_shops=min_shops)
                if digest(candidate)!=original:
                    raise RuntimeError("Cross-store normalization changed decoded observations")
                perf=benchmark(candidate,repeats=3)
                samples.append({"name":name,"bytes":candidate.stat().st_size,
                    "saved_bytes":source.stat().st_size-candidate.stat().st_size,
                    "performance":perf,**info})
        if source.read_bytes()!=exact_bytes:
            raise RuntimeError("Benchmark mutated canonical HF State")
        row={"part":part["path"],"source_bytes":len(exact_bytes),
             "original_hash":original,"baseline":baseline,"candidates":samples}
        summary.append(row)
        print("FR_CANONICAL_STORAGE_BENCHMARK="+json.dumps(row,ensure_ascii=False),flush=True)
    result={"batch":manifest["batch_id"],"source_bytes":sum(r["source_bytes"] for r in summary),
            "best_candidate_bytes":sum(min([r["source_bytes"]]+[x["bytes"]
                for x in r["candidates"]]) for r in summary),"parts":len(parts)}
    print("FR_CANONICAL_STORAGE_TOTAL="+json.dumps(result,ensure_ascii=False),flush=True)
    return result
if __name__=="__main__":run()
