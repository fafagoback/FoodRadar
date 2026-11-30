"""FR uses a fixed maximum of 8 worker threads; no adaptive learning."""
from __future__ import annotations
import os
from concurrent.futures import ThreadPoolExecutor, as_completed

MAX_WORKER_THREADS = 8

def db_threads():
    available = (len(os.sched_getaffinity(0)) if hasattr(os,"sched_getaffinity")
                 else (os.cpu_count() or 1))
    return max(1,min(MAX_WORKER_THREADS,available))

def run_fixed(items,capture,on_result):
    with ThreadPoolExecutor(max_workers=MAX_WORKER_THREADS) as pool:
        for future in as_completed([pool.submit(capture,item) for item in items]):
            on_result(future.result())
