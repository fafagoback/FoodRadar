"""Shared recovery: only uncommitted leases after all original DB workers stop."""
import json,os,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"src"))
from db_task_pool import DBTaskPool
def recover(pool):
    restarted=0
    for _ in range(1000):
        row=pool.requeue()
        restarted+=int(row["requeued"])
        if int(row["remaining"])==0:break
    else:raise RuntimeError("DB recovery did not drain uncommitted leases")
    status=pool.status()
    if status.get("failed",0):raise RuntimeError("Unresolved failed tasks; preserve current DB")
    active=bool(restarted or status.get("pending",0))
    if path:=os.getenv("GITHUB_OUTPUT"):
        with open(path,"a") as out:out.write("active="+str(active).lower()+"\n")
    print("FR_DB_RECOVERY="+json.dumps({"requeued":restarted,"active":active,"status":status}),flush=True)
    return active
if __name__=="__main__":
    plan=json.loads((ROOT/"data/frt-db-plan.json").read_text())
    recover(DBTaskPool(plan=plan))
