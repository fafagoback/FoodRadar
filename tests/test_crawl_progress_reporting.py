import sys,tempfile,unittest,uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from runner_pool.storage import Pool
from human_report import pool_report,processed_count
from live_pool_worker import execute

class CrawlProgressTests(unittest.TestCase):
    def test_heartbeat_progress_is_fenced_and_not_durable(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool=Pool(Path(tmp)/"pool.sqlite","123",1,"crawl")
            def rpc(w,op,a):return pool.dispatch(w,uuid.uuid4().hex,op,a)
            try:
                rpc(0,"seed",{"epoch":"e","source_sha":"s","rows":[{"sid":"a"},{"sid":"b"}]})
                row=rpc(1,"exchange",{"worker":1,"owner":"x","slots":1})["claimed"][0]
                item={"task_key":row["task_key"],"token":row["lease_token"],"success":False}
                pulse={"action":"pulse","worker":1,"owner":"x","observed_done":[item,item]}
                status=rpc(1,"control",pulse)
                self.assertEqual(status,{"pending":1,"local_done":1})
                self.assertTrue(pool.worker_open(1))
                self.assertEqual(pool.progress_stats()["failed_capture"],1)
                self.assertEqual(processed_count("crawl",status),1)
                self.assertEqual(processed_count("db",status),1)
                msg=pool_report("crawl",status,2,1,1,60,0)
                self.assertIn("已處理 1 家（50.00%）",msg)
                self.assertIn("已提交 0 家",msg)
                rpc(0,"requeue_worker",{"worker":1})
                row2=rpc(2,"exchange",{"worker":2,"owner":"y","slots":1})["claimed"][0]
                self.assertEqual(row2["task_key"],row["task_key"])
                self.assertEqual(rpc(1,"control",pulse),{"pending":1,"running":1})
                item2={"task_key":row2["task_key"],"token":row2["lease_token"]}
                rpc(2,"control",{"action":"pulse","worker":2,"owner":"y","observed_done":[item2]})
                rpc(2,"finalize",{"owner":"y","artifact_id":1,"batch_name":"b","finished":[item2]})
                self.assertEqual(rpc(2,"control",{"action":"pulse","worker":2,"owner":"y","observed_done":[item2]}),{"pending":1,"completed":1})
            finally:pool.db.close()

    def test_progress_uses_existing_pulse_and_single_upload(self):
        state={"pending":4,"running":0,"local_done":0,"completed":0}
        todo=list(range(4)); notices=set(); uploads=[]
        def claim(n):
            items=todo[:n];del todo[:n]
            state["pending"]-=len(items);state["running"]+=len(items)
            return [{"sid":str(x)} for x in items]
        def progress(leases):
            for lease in leases:
                if lease["sid"] not in notices:
                    notices.add(lease["sid"]);state["running"]-=1;state["local_done"]+=1
            return dict(state)
        def publish(seq,rows):
            uploads.append((seq,len(rows),len(notices)))
            state.update(running=0,local_done=0,completed=len(rows))
            return len(rows)
        result=execute(expected=4,threads=2,claim=claim,pulse=lambda:dict(state),
                       progress_pulse=progress,process=lambda l:l["sid"],publish=publish,
                       retry=lambda l,e:self.fail(str(e)),single_artifact=True,pulse_interval=.01)
        self.assertEqual(uploads,[(1,4,4)])
        self.assertEqual(result["committed"],4)

    def test_retiring_worker_keeps_completed_artifact_and_releases_pending(self):
        state={"pending":2,"running":0,"completed":0}
        stopped=False;calls=[];uploads=[]
        def claim(n):
            state.update(pending=state["pending"]-1,running=1)
            return [{"sid":"a"}]
        def process(lease):
            nonlocal stopped
            stopped=True
            return lease["sid"]
        def publish(seq,rows):
            uploads.append(len(rows));state.update(running=0,completed=1);return len(rows)
        result=execute(expected=2,threads=1,claim=claim,pulse=lambda:dict(state),process=process,
            publish=publish,retry=lambda l,e:self.fail(str(e)),single_artifact=True,retire_worker=lambda:stopped,pulse_interval=.01)
        self.assertEqual(uploads,[1])
        self.assertEqual(result["committed"],1)
        self.assertEqual(state["pending"],1)

    def test_cooldown_ends_without_extra_claim_backoff(self):
        import time
        state={"pending":1,"running":0,"completed":0}
        end=time.monotonic()+.12;claims=[]
        def claim(n):
            claims.append(time.monotonic())
            if not state["pending"]:return []
            state.update(pending=0,running=1)
            return [{"sid":"a"}]
        def publish(seq,rows):
            state.update(running=0,completed=1);return 1
        result=execute(expected=1,threads=1,claim=claim,pulse=lambda:dict(state),
            process=lambda l:"ok",publish=publish,retry=lambda l,e:self.fail(str(e)),
            single_artifact=True,stop_claim=lambda:time.monotonic()<end,
            cooldown_remaining=lambda:max(0,end-time.monotonic()),pulse_interval=.01)
        self.assertGreaterEqual(claims[0],end)
        self.assertLess(claims[0]-end,.75)
        self.assertGreater(result["cooldown_idle_seconds"],0)

if __name__=="__main__":unittest.main()
