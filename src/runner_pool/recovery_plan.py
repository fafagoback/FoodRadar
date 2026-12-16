"""Prepare a second coordinator in the same workflow run after all prior writers stop."""
import argparse,json,os,uuid
from pathlib import Path
from .service import file_identity
from .storage import Pool
from .recover_artifacts import reconcile

NONTERMINAL=("pending","retry","running","local_done")

def prepare(pool,*,recover=reconcile):
    before=pool.status()
    total=sum(before.values())
    if total<=0:raise ValueError("Empty recovery roster")
    recovered=0
    if any(before.get(k,0) for k in NONTERMINAL):
        recovered=recover(pool)
        for slot in range(1,16):
            pool.dispatch(0,uuid.uuid4().hex,"requeue_worker",{"worker":slot})
    status=pool.status()
    if sum(status.values())!=total or any(status.get(k,0) for k in ("running","local_done","retry")):
        raise ValueError("Recovery left an inconsistent roster")
    if pool.phase=="db" and status.get("failed",0):
        raise RuntimeError("Unresolved DB store failures; keep existing website")
    # If reconciliation finished the final pending store, persist a new
    # snapshot even without new workers. The caller uploads the prepared seed.
    return {"active":bool(status.get("pending",0)),"recovered":recovered,"status":status}

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--phase",required=True,choices=["crawl","db"])
    p.add_argument("--pool",type=Path,required=True)
    a=p.parse_args()
    run,attempt,phase=file_identity(a.pool)
    from pool_identity import identity
    if phase!=a.phase or identity({"pool_run_id":run,"pool_attempt":attempt})!=(run,attempt):
        raise ValueError("Recovery must use the same original workflow or explicitly authorized resume")
    pool=Pool(a.pool,run,attempt,phase)
    try:result=prepare(pool)
    finally:pool.db.close()
    with open(os.environ["GITHUB_OUTPUT"],"a") as f:
        f.write("active="+str(result["active"]).lower()+"\n")
    print("RUNNER_RECOVERY_PLAN="+json.dumps(result),flush=True)

if __name__=="__main__":main()
