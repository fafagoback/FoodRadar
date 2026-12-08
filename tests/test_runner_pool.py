import os,tempfile,time,unittest,uuid,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from runner_pool.storage import Pool

class PoolTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.p=Pool(Path(self.temp.name)/"pool.sqlite","123",1,"crawl",lease=.05)
        self.rpc(0,"seed",{"epoch":"e","source_sha":"s","rows":[{"sid":"a"},{"sid":"b"}]})
    def tearDown(self):self.p.db.close();self.temp.cleanup()
    def rpc(self,peer,op,args,rid=None):return self.p.dispatch(peer,rid or uuid.uuid4().hex,op,args)
    def claim(self,w,rid=None):
        return self.rpc(w,"exchange",{"worker":w,"owner":str(w),"slots":1,"finished":[]},rid)["claimed"][0]
    def test_idempotency_and_fencing(self):
        r=self.claim(1,"same");self.assertEqual(r,self.claim(1,"same"))
        s=self.claim(2);self.assertNotEqual(r["task_key"],s["task_key"])
        with self.assertRaises(ValueError):self.rpc(2,"finalize",{"owner":"1","artifact_id":1,"batch_name":"b","finished":[{"task_key":r["task_key"],"token":r["lease_token"]}]})
        args={"owner":"1","artifact_id":1,"batch_name":"b","finished":[{"task_key":r["task_key"],"token":r["lease_token"]}]}
        self.assertEqual(self.rpc(1,"finalize",args)["completed"],1)
        self.assertEqual(self.rpc(1,"finalize",args)["completed"],1)
    def test_expire_reclaim(self):
        r=self.claim(1);time.sleep(.065);s=self.claim(2)
        self.assertEqual(r["task_key"],s["task_key"])
        self.assertNotEqual(r["lease_token"],s["lease_token"])
        with self.assertRaises(ValueError):self.rpc(1,"finalize",{"owner":"1","artifact_id":1,"batch_name":"b","finished":[{"task_key":r["task_key"],"token":r["lease_token"]}]})
    def test_report_reader_does_not_wait_for_writer_lock(self):
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=1) as executor:
            with self.p.lock:
                self.p.db.execute("BEGIN IMMEDIATE")
                try:
                    self.p.db.execute("UPDATE tasks SET status='running' WHERE sid='a'")
                    # A separate reader sees the committed snapshot, even while
                    # the shared writer lock and an actual transaction are held.
                    status,outcomes=executor.submit(self.p.report_snapshot).result(timeout=2)
                    self.assertEqual(status,{"pending":2})
                    self.assertEqual(outcomes,{"success":0,"failed_capture":0,"unknown":0})
                    self.assertEqual(self.p._transaction_status(),{"pending":1,"running":1})
                    self.p.db.execute("COMMIT")
                except BaseException:
                    if self.p.db.in_transaction:self.p.db.execute("ROLLBACK")
                    raise
            self.assertEqual(self.p.status(),{"pending":1,"running":1})
    def test_snapshot(self):
        self.claim(1)
        snap=Path(self.temp.name)/"backup.sqlite";self.p.backup(snap)
        p=Pool(snap,"123",1,"crawl")
        self.assertEqual(p.status(),{"pending":1,"running":1})
        with self.assertRaises(ValueError):Pool(snap,"456",1,"crawl")
        p.db.close()

    def test_db_claim_finalize_digest_and_resume(self):
        p=Pool(Path(self.temp.name)/"db.sqlite","123",1,"db")
        try:
            def rpc(w,op,a,rid=None):return p.dispatch(w,rid or uuid.uuid4().hex,op,a)
            rpc(0,"seed",{"rows":[{"store_uuid":"a","source":{"source_run_id":"123"},"priority":1}]})
            r=rpc(1,"claim",{"worker":1,"request_id":"one"},"one")["claimed"]
            self.assertEqual(rpc(1,"claim",{"worker":1,"request_id":"one"},"one")["claimed"],r)
            result={"worker":1,"artifact":"artifact-1","rows":[{"store_uuid":"a","token":r["lease_token"],"sha256":"a"*64}]}
            self.assertEqual(rpc(1,"finalize_batch",result)["completed"],1)
            self.assertEqual(rpc(1,"finalize_batch",result)["completed"],1)
            self.assertEqual(rpc(0,"status",{}),{"completed":1})
            self.assertEqual(rpc(0,"results",{"mode":"artifact_digest_v1"})["groups"][0]["count"],1)
        finally:p.db.close()

    def test_compact_snapshot_preserves_live_receipts(self):
        row=self.claim(1,"stable")
        snap=Path(self.temp.name)/"compact.sqlite"
        self.p.backup(snap,compact=True)
        p=Pool(snap,"123",1,"crawl")
        self.assertEqual(p.status(),{"pending":1,"running":1})
        self.assertEqual(p.db.execute("SELECT count(*) FROM replies").fetchone()[0],0)
        self.assertEqual(self.claim(1,"stable"),row)
        p.db.close()

if __name__=="__main__":unittest.main()
