"""Run-local, transactional store queue. No network or external DB dependency."""
import hashlib,json,sqlite3,time,uuid,threading,datetime
from pathlib import Path

STATES=("pending","retry","running","local_done","completed","failed")
def encode(v):return json.dumps(v,separators=(",",":"),ensure_ascii=False,sort_keys=True)
def digest(lines):return hashlib.sha256("\n".join(lines).encode()).hexdigest()

class Pool:
    def __init__(self,path,run,attempt,phase,lease=600,max_attempts=3):
        if phase not in ("crawl","db"):raise ValueError("invalid phase")
        self.run,self.attempt,self.phase=str(run),int(attempt),phase
        self.lease,self.max_attempts=lease,max_attempts
        self.lock=threading.RLock()
        self.read_uri=Path(path).resolve().as_uri()+"?mode=ro"
        self.db=sqlite3.connect(path,check_same_thread=False,isolation_level=None)
        self.db.row_factory=sqlite3.Row
        self.db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS tasks(
          id INTEGER PRIMARY KEY, sid TEXT UNIQUE NOT NULL, priority INTEGER NOT NULL,
          payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
          worker INTEGER, owner TEXT, token TEXT, expires REAL, tries INTEGER NOT NULL DEFAULT 0,
          result TEXT NOT NULL DEFAULT '{}');
        CREATE INDEX IF NOT EXISTS pick ON tasks(status,priority DESC,id);
        CREATE INDEX IF NOT EXISTS expiry ON tasks(status,expires);
        CREATE INDEX IF NOT EXISTS worker_tasks ON tasks(worker,status,expires);
        CREATE TABLE IF NOT EXISTS replies(peer INTEGER NOT NULL,rid TEXT NOT NULL,body TEXT NOT NULL,reply TEXT NOT NULL,
          PRIMARY KEY(peer,rid));
        """)
        ident=encode([self.run,self.attempt,self.phase])
        self.db.execute("INSERT OR IGNORE INTO meta VALUES('identity',?)",(ident,))
        if self.db.execute("SELECT value FROM meta WHERE key='identity'").fetchone()[0]!=ident:
            raise ValueError("pool identity mismatch")
        # Rebuild once when opening a new/recovered snapshot. Transactional
        # triggers maintain counts thereafter; heartbeats no longer scan tasks.
        if "observed_ok" not in {r[1] for r in self.db.execute("PRAGMA table_info(tasks)")}:
            self.db.execute("ALTER TABLE tasks ADD COLUMN observed_ok INTEGER")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS task_counts(status TEXT NOT NULL,outcome INTEGER NOT NULL,n INTEGER NOT NULL,PRIMARY KEY(status,outcome));
        DELETE FROM task_counts;
        INSERT INTO task_counts SELECT status,coalesce(observed_ok,-1),count(*) FROM tasks GROUP BY status,coalesce(observed_ok,-1);
        CREATE TRIGGER IF NOT EXISTS count_insert AFTER INSERT ON tasks BEGIN
          INSERT INTO task_counts VALUES(new.status,coalesce(new.observed_ok,-1),1) ON CONFLICT(status,outcome) DO UPDATE SET n=n+1;
        END;
        CREATE TRIGGER IF NOT EXISTS count_delete AFTER DELETE ON tasks BEGIN
          UPDATE task_counts SET n=n-1 WHERE status=old.status AND outcome=coalesce(old.observed_ok,-1);
        END;
        CREATE TRIGGER IF NOT EXISTS count_update AFTER UPDATE OF status,observed_ok ON tasks
        WHEN old.status<>new.status OR old.observed_ok IS NOT new.observed_ok BEGIN
          UPDATE task_counts SET n=n-1 WHERE status=old.status AND outcome=coalesce(old.observed_ok,-1);
          INSERT INTO task_counts VALUES(new.status,coalesce(new.observed_ok,-1),1) ON CONFLICT(status,outcome) DO UPDATE SET n=n+1;
        END;
        """)
    @staticmethod
    def _counts(db):
        status={};outcomes={-1:0,0:0,1:0}
        for state,outcome,n in db.execute("SELECT status,outcome,n FROM task_counts WHERE n>0"):
            status[state]=status.get(state,0)+n
            if state in ("local_done","completed"):
                outcomes[outcome]=outcomes.get(outcome,0)+n
        return status,{"success":outcomes[1],"failed_capture":outcomes[0],"unknown":outcomes[-1]}
    def report_snapshot(self):
        # WAL readers see committed counters without acquiring the writer lock.
        # One short SELECT keeps statuses and outcome counts in the same snapshot.
        db=sqlite3.connect(self.read_uri,uri=True,timeout=5)
        try:return self._counts(db)
        finally:db.close()
    def status(self):
        return self.report_snapshot()[0]
    def progress_stats(self):
        return self.report_snapshot()[1]
    def _transaction_status(self):
        # RPC responses must see their own uncommitted changes. The caller
        # already owns the write transaction; do not open a second connection.
        return self._counts(self.db)[0]
    def worker_open(self,worker):
        with self.lock:
            return bool(self.db.execute("SELECT 1 FROM tasks WHERE worker=? AND status IN ('running','local_done') LIMIT 1",(worker,)).fetchone())
    def expire(self,now):
        self.db.execute("""UPDATE tasks SET status=CASE WHEN tries>=? THEN 'failed' ELSE 'pending' END,
          worker=NULL,owner=NULL,token=NULL,expires=NULL,result=? WHERE status IN ('running','local_done') AND expires<=?""",
          (self.max_attempts,encode({"reason":"expired worker lease"}),now))
    def row(self,r):
        payload=json.loads(r["payload"]);result=json.loads(r["result"])
        exp=datetime.datetime.fromtimestamp(r["expires"],datetime.timezone.utc).isoformat() if r["expires"] else None
        if self.phase=="db":
            return {"id":r["id"],"store_uuid":r["sid"],"source":payload,"status":r["status"],"worker_id":r["worker"],
                    "lease_token":r["token"],"retry_count":r["tries"],"lease_expires_at":exp,"result":result}
        if r["owner"]:result["owner"]=r["owner"]
        return {"id":r["id"],"task_key":r["sid"],"task_type":"store","parent_id":None,"payload":payload,
                "priority":r["priority"],"status":r["status"],"worker_id":r["worker"],
                "lease_token":r["token"],"retry_count":r["tries"],"lease_expires_at":exp,"result":result}
    def dispatch(self,peer,rid,op,args):
        # Commit the mutation AND the response together. A lost reply cannot claim twice.
        body=encode([op,args])
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                old=self.db.execute("SELECT body,reply FROM replies WHERE peer=? AND rid=?",(peer,rid)).fetchone()
                if old:
                    if old["body"]!=body:raise ValueError("request ID reused with different body")
                    result=json.loads(old["reply"])
                else:
                    result=self.command(peer,op,args)
                    self.db.execute("INSERT INTO replies VALUES(?,?,?,?)",(peer,rid,body,encode(result)))
                self.db.execute("COMMIT")
                return result
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
    def command(self,peer,op,a):
        if str(a.get("pool_run_id",self.run))!=self.run or int(a.get("pool_attempt",self.attempt))!=self.attempt:
            raise ValueError("foreign pool")
        if "resume_target_run_id" in a and str(a["resume_target_run_id"])!=self.run:raise ValueError("foreign resume")
        now=time.time(); db=self.db
        admin=peer==0
        if op in ("seed","reset","requeue","requeue_worker","purge","cleanup","seed_from_crawl") and not admin:raise ValueError("admin only")
        if op=="hello":return {"ready":True,"phase":self.phase}
        if op=="seed":
            if len(a["rows"])>1000:raise ValueError("seed chunk too large")
            n=0
            for item in a["rows"]:
                sid=item["sid"] if self.phase=="crawl" else item["store_uuid"]
                if not isinstance(sid,str) or not 0<len(sid)<=128:raise ValueError("invalid store")
                if self.phase=="crawl":
                    p={"sid":sid,"epoch":a["epoch"],"source_sha":a["source_sha"]};w=int(item.get("weight",400))
                else:p=item["source"];w=int(item.get("priority",0))
                payload=encode(p)
                old=db.execute("SELECT priority,payload FROM tasks WHERE sid=?",(sid,)).fetchone()
                if old:
                    if (old[0],old[1])!=(w,payload):raise ValueError("roster changed")
                    continue
                n+=db.execute("INSERT INTO tasks(sid,priority,payload) VALUES(?,?,?)",(sid,w,payload)).rowcount
            return {"inserted":n}
        if op=="read":
            if a.get("mode")=="roster_summary_v1":
                rows=list(db.execute("SELECT sid,priority,payload FROM tasks ORDER BY sid"))
                return {"identity_ok":all(json.loads(r["payload"]).get("epoch")==a["epoch"] and json.loads(r["payload"]).get("source_sha")==a["source_sha"] for r in rows),
                        "count":len(rows),"digest":digest([r["sid"] for r in rows]),
                        "weight_digest":digest([f'{r["sid"]}:{r["priority"]}' for r in rows])}
            return [self.row(r) for r in db.execute("SELECT * FROM tasks WHERE id>? ORDER BY id LIMIT 1000",(int(a.get("after",0)),))]
        if op in ("status","control"):
            action=a.get("action","status")
            if action=="pulse":
                w=int(a["worker"]);owner=a.get("owner")
                if not admin and w!=peer:raise ValueError("worker mismatch")
                self.expire(now)
                db.execute("UPDATE tasks SET expires=? WHERE worker=? AND status IN ('running','local_done') AND expires>? AND expires<? AND (? IS NULL OR owner=?)",
                           (now+self.lease,w,now,now+self.lease/2,owner,owner))
                # Observational progress only: retain the same lease, owner, retry
                # budget and final Artifact requirement. Stale/duplicate notices
                # must never interrupt the heartbeat or revive completed tasks.
                if self.phase=="db" or owner is not None:
                    notices=a.get("observed_done",[])
                    if isinstance(notices,list):
                        for item in notices[:256]:
                            if not isinstance(item,dict) or not isinstance(item.get("task_key"),str) or not isinstance(item.get("token"),str):continue
                            outcome=item.get("success")
                            db.execute("UPDATE tasks SET status='local_done',observed_ok=? WHERE sid=? AND worker=? AND token=? AND (? IS NULL OR owner=?) AND status='running' AND expires>?",
                                       (int(outcome) if type(outcome) is bool else None,item["task_key"],w,item["token"].replace("-",""),owner,owner,now))
            elif action=="release":
                w=int(a["worker"]);owner=a["owner"]
                if not admin and w!=peer:raise ValueError("worker mismatch")
                n=db.execute("UPDATE tasks SET status='pending',tries=max(0,tries-1),worker=NULL,owner=NULL,token=NULL,expires=NULL,observed_ok=NULL WHERE sid=? AND worker=? AND owner=? AND token=? AND status='running' AND expires>?",
                             (a["store_uuid"],w,owner,a["token"].replace("-",""),now)).rowcount
                return {"updated":n,**self._transaction_status()}
            elif action=="retry":
                w=int(a["worker"]);owner=a.get("owner")
                if not admin and w!=peer:raise ValueError("worker mismatch")
                n=db.execute("""UPDATE tasks SET status=CASE WHEN tries>=? THEN 'failed' ELSE 'pending' END,worker=NULL,owner=NULL,token=NULL,expires=NULL,result=?
                  WHERE sid=? AND worker=? AND token=? AND status IN ('running','local_done') AND expires>? AND (? IS NULL OR owner=?)""",
                  (self.max_attempts,encode({"reason":str(a.get("reason",""))[:512]}),a["store_uuid"],w,a["token"].replace("-",""),now,owner,owner)).rowcount
                return {"updated":n,**self._transaction_status()}
            elif action!="status":raise ValueError("invalid control action")
            return self._transaction_status()
        if op in ("claim","exchange"):
            w=int(a["worker"]);owner=a.get("owner")
            if not admin and w!=peer:raise ValueError("worker mismatch")
            slots=1 if op=="claim" else int(a["slots"])
            if not 0<=slots<=8:raise ValueError("invalid slot count")
            self.expire(now)
            finished=a.get("finished",[])
            for item in finished:
                if not db.execute("UPDATE tasks SET status='local_done' WHERE sid=? AND worker=? AND token=? AND owner=? AND status IN ('running','local_done') AND expires>?",
                    (item["task_key"],w,item["token"].replace("-",""),owner,now)).rowcount:raise ValueError("stale local completion")
            ids=[r[0] for r in db.execute("SELECT id FROM tasks WHERE status='pending' ORDER BY priority DESC,id LIMIT ?",(slots,))]
            rows=[]
            for ident in ids:
                tok=uuid.uuid4().hex
                db.execute("UPDATE tasks SET status='running',observed_ok=NULL,worker=?,owner=?,token=?,expires=?,tries=tries+1 WHERE id=?",
                           (w,owner,tok,now+self.lease,ident))
                rows.append(self.row(db.execute("SELECT * FROM tasks WHERE id=?",(ident,)).fetchone()))
            drained=not db.execute("SELECT 1 FROM tasks WHERE status IN ('pending','retry','running','local_done') LIMIT 1").fetchone()
            return {"claimed":rows[0] if rows else None,"drained":drained} if op=="claim" else {"claimed":rows,"drained":drained,"finished":len(finished)}
        if op in ("finalize","finalize_batch","finish","local_done","fail"):
            w=int(a.get("worker",peer));owner=a.get("owner")
            if not admin and w!=peer:raise ValueError("worker mismatch")
            if op=="finalize":
                if not a.get("artifact_id") or not a.get("batch_name"):raise ValueError("durable artifact required")
                rows=[(r["task_key"],r["token"],{"artifact_id":a["artifact_id"],"batch_name":a["batch_name"]}) for r in a["finished"]]
            elif op=="finalize_batch":
                if not a.get("artifact"):raise ValueError("durable artifact required")
                rows=[(r["store_uuid"],r["token"],{"artifact":a["artifact"],"sha256":r["sha256"]}) for r in a["rows"]]
            else:
                result=a.get("result",{})
                if op=="finish" and not result.get("artifact"):raise ValueError("durable artifact required")
                rows=[(a["store_uuid"],a["token"],result)]
            state={"local_done":"local_done","fail":"failed"}.get(op,"completed")
            for sid,tok,result in rows:
                tok=tok.replace("-","")
                row=db.execute("SELECT * FROM tasks WHERE sid=?",(sid,)).fetchone()
                if not row or row["worker"]!=w or row["token"]!=tok or (owner is not None and row["owner"]!=owner):raise ValueError("stale completion")
                payload=encode(result)
                if row["status"]==state and (state=="local_done" or row["result"]==payload):continue
                if row["status"] not in ("running","local_done") or row["expires"]<=now:raise ValueError("expired completion")
                db.execute("UPDATE tasks SET status=?,result=?,expires=? WHERE id=?",(state,payload,row["expires"] if state=="local_done" else None,row["id"]))
            return {"completed":len(rows),"updated":len(rows)}
        if op=="results":
            if a.get("mode")=="artifact_digest_v1":
                groups={}
                for r in db.execute("SELECT sid,result FROM tasks WHERE status='completed' ORDER BY sid"):
                    v=json.loads(r["result"]);groups.setdefault(v["artifact"],[]).append(r["sid"]+":"+v["sha256"])
                return {"mode":"artifact_digest_v1","groups":[{"artifact":k,"count":len(v),"sha256":digest(v)} for k,v in sorted(groups.items())]}
            return [{"id":r["id"],"store_uuid":r["sid"],"status":r["status"],"result":json.loads(r["result"])} for r in db.execute(
                "SELECT * FROM tasks WHERE status IN ('completed','failed') AND id>? ORDER BY id LIMIT 1000",(int(a.get("after_id",0)),))]
        if op=="requeue_worker":
            worker=int(a["worker"])
            n=db.execute("""UPDATE tasks SET status='pending',tries=max(0,tries-1),
                worker=NULL,owner=NULL,token=NULL,expires=NULL,result=?
                WHERE worker=? AND status IN ('running','local_done')""",
                (encode({"reason":"worker disconnected"}),worker)).rowcount
            return {"requeued_or_failed":n}
        if op in ("requeue","reset"):
            n=db.execute("UPDATE tasks SET status='pending',worker=NULL,owner=NULL,token=NULL,expires=NULL WHERE status IN ('running','local_done') AND tries<?",(self.max_attempts,)).rowcount
            db.execute("UPDATE tasks SET status='failed',expires=NULL WHERE status IN ('running','local_done') AND tries>=?",(self.max_attempts,))
            return {"requeued":n,"remaining":0,"reset":n}
        if op in ("cleanup","purge"):
            if db.execute("SELECT 1 FROM tasks WHERE status IN ('running','local_done') LIMIT 1").fetchone():raise ValueError("live pool")
            if op=="cleanup" and db.execute("SELECT 1 FROM tasks WHERE status NOT IN ('completed','failed') LIMIT 1").fetchone():raise ValueError("incomplete pool")
            return {"deleted":db.execute("DELETE FROM tasks").rowcount}
        raise ValueError("unsupported pool operation "+op)
    def recover_verified(self,rows):
        """Coordinator-only, after full durable artifact verification and before admission.
        Existing committed results always win; a stale artifact cannot replace one.
        """
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                n=0
                for row in rows:
                    n+=self.db.execute("""UPDATE tasks SET status='completed',observed_ok=NULL,worker=?,owner=?,token=?,
                        expires=NULL,tries=max(1,tries),result=?
                        WHERE sid=? AND status IN ('pending','retry','running','local_done')""",
                        (row["worker"],row.get("owner"),row["token"],encode(row["result"]),row["sid"])).rowcount
                self.db.execute("COMMIT")
                return n
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
    def backup(self,path,compact=False):
        with self.lock:
            dst=sqlite3.connect(path)
            try:self.db.backup(dst)
            finally:dst.close()
        if compact:
            # A snapshot starts a new coordinator/wave. Old wire responses are
            # not valid leases there. Keep the live idempotency log intact.
            with sqlite3.connect(path) as dst:
                dst.execute("DELETE FROM replies")
                dst.commit()
                dst.execute("VACUUM")
