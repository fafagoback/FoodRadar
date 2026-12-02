"""Separate immutable task-pool identity from the runner executing it."""
import os

def identity(document=None):
    doc=document or {}
    actual=str(os.environ["GITHUB_RUN_ID"])
    attempt=int(os.environ.get("GITHUB_RUN_ATTEMPT","1"))
    run=str(doc.get("pool_run_id") or doc.get("run_id") or doc.get("source_run_id") or os.environ.get("FR_POOL_RESUME_RUN") or actual)
    original=int(doc.get("pool_attempt") or doc.get("run_attempt") or os.environ.get("FR_POOL_ATTEMPT","1"))
    if not run.isdecimal() or original<1 or int(run)>int(actual) or (run==actual and original>attempt):
        raise ValueError("Invalid immutable pool identity")
    if run!=actual and os.environ.get("FR_POOL_RESUME_RUN")!=run:
        raise ValueError("Foreign pool requires explicit verified resume source")
    return run,original

def pool_args(run,attempt):
    actual=str(os.environ.get("GITHUB_RUN_ID",run))
    current=int(os.environ.get("GITHUB_RUN_ATTEMPT",str(attempt)))
    if run==actual and attempt==current:return {}
    return {"pool_run_id":str(run),"pool_attempt":int(attempt)}
