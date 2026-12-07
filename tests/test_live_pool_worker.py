import unittest,sys,threading,time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from live_pool_worker import execute
from oidc_rpc import RPCTransientError
from release_policy import finalized_crawl_failures, finished_matrix_failures
class LiveBarrierTests(unittest.TestCase):
    def test_single_artifact_ignores_small_batch_and_finishes_independently(self):
        state={"pending":5,"running":1,"completed":0,"failed":0}
        pending=list(range(5));uploads=[]
        def claim(n):
            rows=pending[:n];del pending[:n]
            state["pending"]-=len(rows);state["running"]+=len(rows)
            return [{"sid":str(x)} for x in rows]
        def publish(seq,rows):
            uploads.append((seq,len(rows)));state["running"]-=len(rows);state["completed"]+=len(rows)
            return len(rows)
        report=execute(expected=6,threads=2,claim=claim,pulse=lambda:dict(state),process=lambda l:l["sid"],publish=publish,retry=lambda l,e:self.fail(str(e)),batch_size=1,flush_seconds=0,pulse_interval=.01,single_artifact=True)
        self.assertEqual(uploads,[(1,5)])
        self.assertEqual(report["committed"],5)
        self.assertEqual(state["running"],1)

    def test_single_artifact_failure_does_not_upload_again(self):
        state={"pending":1,"running":0,"completed":0,"failed":0};uploads=[]
        def claim(n):
            if not state["pending"]:return []
            state.update(pending=0,running=1);return [{"sid":"a"}]
        def publish(seq,rows):
            uploads.append(seq);raise OSError("upload failed")
        with self.assertRaisesRegex(OSError,"upload failed"):
            execute(expected=1,threads=1,claim=claim,pulse=lambda:dict(state),process=lambda l:True,publish=publish,retry=lambda l,e:self.fail("must replace worker"),pulse_interval=.01,single_artifact=True)
        self.assertEqual(uploads,[1])

    def test_idle_helpers_share_executor_without_extra_worker_slots(self):
        state={"pending":1,"running":0,"completed":0,"failed":0}
        def claim(n):
            if not state["pending"]:return []
            state.update(pending=0,running=1)
            return [{"sid":"large"}]
        def process(lease,submit):
            deadline=time.monotonic()+2
            future=None
            while future is None and time.monotonic()<deadline:
                future=submit(lambda:threading.get_ident())
                if future is None:time.sleep(.005)
            self.assertIsNotNone(future)
            self.assertNotEqual(future.result(timeout=1),threading.get_ident())
            return "ok"
        def publish(seq,rows):
            state.update(running=0,completed=1)
            return len(rows)
        result=execute(expected=1,threads=2,claim=claim,pulse=lambda:dict(state),process=process,
            publish=publish,retry=lambda l,e:None,batch_size=1,assist_idle=True)
        self.assertEqual(result["helper_tasks"],1)
        self.assertEqual(result["peak_helpers"],1)
        self.assertEqual(result["committed"],1)

    def test_idle_machine_waits_for_failed_task_and_takes_it(self):
        state={"pending":0,"running":1,"completed":0,"failed":0}
        calls=[];lock=threading.Lock()
        def claim(n):
            with lock:
                if not state["pending"]:return []
                state["pending"]=0;state["running"]=1;return [{"sid":"a"}]
        def pulse():
            with lock:return dict(state)
        def publish(seq,rows):
            with lock:state.update(running=0,completed=1)
            return len(rows)
        def release():
            time.sleep(.25)
            with lock:state.update(running=0,pending=1)
        t=threading.Thread(target=release);t.start()
        result=execute(expected=1,threads=1,claim=claim,pulse=pulse,process=lambda l:calls.append(l["sid"]) or "ok",publish=publish,retry=lambda l,e:None,batch_size=1,flush_seconds=.1)
        t.join();self.assertEqual(calls,["a"]);self.assertEqual(result["committed"],1)
    def test_terminal_failure_is_not_success(self):
        with self.assertRaisesRegex(RuntimeError,"Terminal task failures"):
            execute(expected=1,threads=1,claim=lambda n:[],pulse=lambda:{"failed":1},process=lambda l:None,publish=lambda s,r:0,retry=lambda l,e:None)

    def test_crawl_terminal_threshold_is_inclusive_but_db_stays_strict(self):
        def terminal(good,bad,allow):
            return execute(expected=good+bad,threads=1,claim=lambda n:[],
                pulse=lambda:{"completed":good,"failed":bad},process=lambda l:None,
                publish=lambda s,r:0,retry=lambda l,e:None,allow_store_failures=allow)
        self.assertEqual(terminal(95,5,True)["expected"],100)
        self.assertEqual(terminal(53407,27,True)["expected"],53434)
        with self.assertRaisesRegex(RuntimeError,"Terminal task failures"):
            terminal(94,6,True)
        with self.assertRaisesRegex(RuntimeError,"Terminal task failures"):
            terminal(95,5,False)

    def test_crawl_gate_rejects_missing_unfinished_and_over_budget(self):
        tasks=[str(i) for i in range(100)]
        failed={sid:{"reason":"fixture","attempt":5} for sid in tasks[-5:]}
        state={"tasks":tasks,"completed":dict.fromkeys(tasks[:95]),"pending":list(failed),
               "terminal_failed":failed,"leased":{},"local_done":{},"catalog_groups":{}}
        self.assertEqual(finalized_crawl_failures(state),failed)
        with self.assertRaisesRegex(ValueError,"not fully finalized"):
            finalized_crawl_failures({**state,"terminal_failed":{}})
        with self.assertRaisesRegex(ValueError,"not fully finalized"):
            finalized_crawl_failures({**state,"leased":{"x":{}}})
        more={**failed,tasks[94]:{"reason":"fixture","attempt":5}}
        with self.assertRaisesRegex(ValueError,"exceeds 5%"):
            finalized_crawl_failures({**state,"completed":dict.fromkeys(tasks[:94]),"pending":list(more),"terminal_failed":more})

    def test_finished_matrix_counts_uncommitted_as_failed(self):
        tasks=[str(i) for i in range(100)]
        state={"tasks":tasks,"completed":dict.fromkeys(tasks[:95]),"pending":tasks[95:97],
               "terminal_failed":{tasks[95]:{"reason":"fixture","attempt":5}},
               "leased":{tasks[97]:{"attempt":1}},"local_done":{sid:{"attempt":1} for sid in tasks[98:]},
               "catalog_groups":{}}
        self.assertEqual(set(finished_matrix_failures(state)),set(tasks[-5:]))
        with self.assertRaisesRegex(ValueError,"Invalid whole-store"):
            finished_matrix_failures({**state,"pending":tasks[94:97]})

    def test_failed_upload_releases_lease_and_does_not_mark_completed(self):
        state={"pending":1,"running":0,"completed":0,"failed":0}
        attempts=[]
        def claim(n):
            if not state["pending"]:return []
            state.update(pending=0,running=1)
            return [{"sid":"one"}]
        def retry(lease,error):
            self.assertEqual(state["completed"],0)
            state.update(pending=1,running=0)
        def publish(seq,rows):
            attempts.append(seq)
            if seq==1:raise OSError("fixture artifact upload failed")
            state.update(running=0,completed=1);return len(rows)
        report=execute(expected=1,threads=1,claim=claim,pulse=lambda:dict(state),
                       process=lambda lease:True,publish=publish,retry=retry,batch_size=1)
        self.assertEqual(attempts,[1,2])
        self.assertEqual(report["committed"],1)
        self.assertEqual(report["retries"],1)

    def test_db_pulse_transient_recovers_without_losing_results(self):
        state={"pending":1,"running":0,"completed":0,"failed":0}
        pulses=[];claimed=[];published=[]
        def claim(n):
            if not state["pending"]:return []
            claimed.append("a");state.update(pending=0,running=1)
            return [{"sid":"a"}]
        def pulse():
            pulses.append(1)
            if len(pulses)==1:raise RPCTransientError("temporary HTTP 503")
            return dict(state)
        def publish(seq,rows):
            published.extend(lease["sid"] for lease,_ in rows)
            state.update(running=0,completed=1)
            return len(rows)
        report=execute(expected=1,threads=1,claim=claim,pulse=pulse,process=lambda l:"ok",
            publish=publish,retry=lambda l,e:self.fail("unexpected retry"),batch_size=1,
            pulse_interval=.01,rpc_grace_seconds=5.,rpc_retry_interval=.01)
        self.assertEqual(claimed,["a"])
        self.assertEqual(published,["a"])
        self.assertEqual(report["committed"],1)
        self.assertGreaterEqual(len(pulses),2)

    def test_db_permanent_pulse_error_still_fails(self):
        def pulse():raise RuntimeError("HTTP 403")
        with self.assertRaisesRegex(RuntimeError,"HTTP 403"):
            execute(expected=1,threads=1,claim=lambda n:[],pulse=pulse,
                process=lambda l:None,publish=lambda s,r:0,retry=lambda l,e:None,
                rpc_grace_seconds=240.)

    def test_db_claim_transient_recovers(self):
        state={"pending":1,"running":0,"completed":0,"failed":0}
        calls=[]
        def claim(n):
            calls.append(1)
            if len(calls)==1:raise RPCTransientError("temporary HTTP 503")
            if not state["pending"]:return []
            state.update(pending=0,running=1);return [{"sid":"a"}]
        def publish(seq,rows):
            state.update(running=0,completed=1);return len(rows)
        report=execute(expected=1,threads=1,claim=claim,pulse=lambda:dict(state),
            process=lambda l:"ok",publish=publish,retry=lambda l,e:self.fail("unexpected retry"),
            batch_size=1,pulse_interval=.01,rpc_grace_seconds=5.,rpc_retry_interval=.01)
        self.assertEqual(report["committed"],1)

    def test_db_transient_finalize_reuses_identical_batch(self):
        state={"pending":1,"running":0,"completed":0,"failed":0}
        calls=[]
        def claim(n):
            if not state["pending"]:return []
            state.update(pending=0,running=1);return [{"sid":"a"}]
        def publish(seq,rows):
            calls.append((seq,tuple(r[0]["sid"] for r in rows)))
            if len(calls)==1:raise RPCTransientError("lost finalize reply")
            state.update(running=0,completed=1);return len(rows)
        result=execute(expected=1,threads=1,claim=claim,pulse=lambda:dict(state),
            process=lambda l:"ok",publish=publish,retry=lambda l,e:self.fail("durable batch requeued"),
            batch_size=1,pulse_interval=.01,rpc_grace_seconds=5.,rpc_retry_interval=.01)
        self.assertEqual(calls,[(1,("a",)),(1,("a",))])
        self.assertEqual(result["committed"],1)

    def test_transient_retry_report_preserves_other_inflight_results(self):
        state={"pending":2,"running":0,"completed":0,"failed":0}
        pending=["bad","good"]; attempts={}; reports=[]; committed=[]
        def claim(n):
            rows=pending[:n];del pending[:n]
            state["pending"]-=len(rows);state["running"]+=len(rows)
            return [{"sid":sid} for sid in rows]
        def process(lease):
            sid=lease["sid"];attempts[sid]=attempts.get(sid,0)+1
            if sid=="bad" and attempts[sid]==1:raise ValueError("first processing failure")
            return sid
        def retry(lease,error):
            reports.append(lease["sid"])
            if len(reports)==1:raise RPCTransientError("lost retry response")
            pending.append(lease["sid"]);state["pending"]+=1;state["running"]-=1
        def publish(seq,rows):
            committed.extend(v for _,v in rows)
            state["running"]-=len(rows);state["completed"]+=len(rows)
            return len(rows)
        out=execute(expected=2,threads=2,claim=claim,pulse=lambda:dict(state),
            process=process,publish=publish,retry=retry,batch_size=1,
            pulse_interval=.01,rpc_grace_seconds=5,rpc_retry_interval=.01)
        self.assertEqual(reports,["bad","bad"])
        self.assertCountEqual(committed,["good","bad"])
        self.assertEqual(out["committed"],2)
        self.assertEqual(out["retries"],1)
