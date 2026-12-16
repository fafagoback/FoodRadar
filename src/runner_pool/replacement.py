"""Dynamic replacement of run-local UDP workers. Artifacts carry signaling only.
Each logical slot has a chain of fresh hosted Runner jobs, one at a time.
New generations have distinct wire identities/keys; old leases are fenced.
"""
import concurrent.futures,json,math,os,secrets,subprocess,tempfile,threading,time,uuid
from pathlib import Path
from .network import Peer
from .runtime import artifact,context,publish_signal,recover_signal
from oidc_rpc import RPCTransientError

SLOTS=15

def wave_marker(prefix,label):
    with tempfile.TemporaryDirectory() as tmp:
        try:return bool(artifact("recover",prefix+"-"+label,tmp))
        except (RuntimeError,OSError,subprocess.TimeoutExpired):return False

def pool_empty(prefix):
    # Only the durable terminal marker denotes completed work.
    return wave_marker(prefix,"empty")

def pool_draining(prefix):
    return wave_marker(prefix,"drain")

def mark_empty(prefix):
    mark_wave_stop(prefix,"empty")

def mark_wave_stop(prefix,label):
    if label not in ("empty","drain","admitted"):raise ValueError("Invalid wave marker")
    with tempfile.TemporaryDirectory() as tmp:
        Path(tmp,label+".json").write_text("{}")
        result=artifact("upload",prefix+"-"+label,tmp)
        if not result or not result.get("id"):raise RuntimeError("Pool stop marker not durable")

def physical_id(slot,generation):
    if not 1<=slot<=SLOTS or generation<1:raise ValueError("invalid worker identity")
    return (generation-1)*SLOTS+slot
def identity(physical):
    if physical<1:raise ValueError("invalid physical peer")
    return (physical-1)%SLOTS+1,(physical-1)//SLOTS+1

from human_report import diagnostic

class Registry:
    def __init__(self,pool,offline_seconds=60):
        self.pool=pool;self.offline_seconds=offline_seconds;self.lock=threading.RLock()
        self.active={};self.highest={};self.proofs={};self.last={};self.finished=set()
        self.history=[];self.revoked=[];self.peak=0;self.draining=False
        # Keep cooldown and hard stop in the existing SQLite checkpoint, so a
        # coordinator recovery wave cannot discard upstream rate restrictions.
        self.rate_states={}
        if pool.phase=="crawl":
            with pool.lock:
                row=pool.db.execute("SELECT value FROM meta WHERE key='crawl_rate_states'").fetchone()
                if row:
                    for slot,state in json.loads(row[0]).items():
                        remaining=max(0.,state.pop("until_wall")-time.time())
                        self.rate_states[int(slot)]={**state,"until":time.monotonic()+remaining}
        from .telemetry import Telemetry
        self.telemetry=Telemetry()
    def begin_drain(self):
        with self.lock:self.draining=True
    def _revoke(self,slot,reason):
        physical=self.active.pop(slot)
        result=self.pool.dispatch(0,uuid.uuid4().hex,"requeue_worker",{"worker":slot})
        self.revoked.append({"slot":slot,"physical":physical,"reason":reason,**result})
    def dispatch(self,physical,rid,op,a):
        slot,generation=identity(physical)
        with self.lock:
            if op in ("slot_probe","slot_confirm"):
                if self.terminal():return {"terminal":True}
                if self.draining:return {"wave_draining":True}
            if op=="slot_probe":
                if generation<self.highest.get(slot,0):raise ValueError("stale generation")
                nonce=a["nonce"]
                if not isinstance(nonce,str) or len(nonce)!=32:raise ValueError("invalid nonce")
                proofs=self.proofs.setdefault(physical,{})
                if len(proofs)>=12 and nonce not in proofs:raise ValueError("probe limit")
                return {"nonce":nonce,"proof":proofs.setdefault(nonce,secrets.token_hex(16))}
            if op=="slot_confirm":
                proofs=a["proofs"];rtt=float(a["rtt_ms"])
                known=self.proofs.get(physical,{})
                if len(proofs)!=3 or len(set(proofs))!=3 or not set(proofs)<=set(known.values()) or not 0<=rtt<=2000:
                    raise ValueError("invalid round-trip proof")
                if self.active.get(slot)==physical:
                    self.last[physical]=time.monotonic()
                    return {"slot":slot,"generation":generation,"admitted":True}
                if generation<=self.highest.get(slot,0):raise ValueError("stale generation")
                if slot in self.active:
                    self._revoke(slot,"replacement")
                self.finished.discard(slot)
                self.highest[slot]=generation;self.active[slot]=physical;self.last[physical]=time.monotonic()
                self.history.append({"slot":slot,"generation":generation,"physical":physical,"rtt_ms":rtt})
                self.peak=max(self.peak,len(self.active))
                # Normal initial admissions are reflected in the periodic totals.
                # Replacement is exceptional and remains immediately visible.
                if generation>1:
                    diagnostic("SLOT_ADMITTED="+json.dumps(self.history[-1]), f"第 {slot:02d} 號工作機已成功替補。")
                return {"slot":slot,"generation":generation,"admitted":True}
            if self.active.get(slot)!=physical:raise ValueError("not admitted or stale generation")
            self.last[physical]=time.monotonic()
            if op=="crawl_rate_state":
                if self.pool.phase!="crawl":raise ValueError("rate state is crawl-only")
                now=time.monotonic()
                prior=self.rate_states.get(slot,{})
                sample=a.get("state")
                if sample is not None:
                    stage=sample.get("stage")
                    remaining=sample.get("remaining_seconds")
                    interval=sample.get("interval_seconds")
                    count=sample.get("legacy_throttles")
                    blocked=sample.get("blocked")
                    if (type(stage) is not int or stage not in (0,1,2)
                        or type(count) is not int or not 0<=count<=10**9
                        or type(blocked) is not bool
                        or any(type(v) not in (float,int) or not math.isfinite(v) or v<0 for v in (remaining,interval))
                        or not 0<interval<=2):
                        raise ValueError("invalid rate state")
                    highest=max(stage,prior.get("stage",0))
                    prior={"stage":highest,"until":max(prior.get("until",0),now+remaining),
                           "interval_seconds":max(prior.get("interval_seconds",0),interval),
                           "legacy_throttles":max(prior.get("legacy_throttles",0),count),
                           "blocked":bool(prior.get("blocked") or blocked)}
                    self.rate_states[slot]=prior
                    with self.pool.lock:
                        saved={str(k):{**{n:v for n,v in st.items() if n!="until"},
                                      "until_wall":time.time()+max(0.,st["until"]-time.monotonic())}
                               for k,st in self.rate_states.items()}
                        self.pool.db.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('crawl_rate_states',?)",(json.dumps(saved),))
                if not prior:return {}
                return {**{k:v for k,v in prior.items() if k!="until"},
                        "remaining_seconds":max(0.,prior["until"]-now)}
            if "crawl_telemetry" in a:
                # Strip before the SQLite dispatch/reply journal. No new DB writes.
                sample=a["crawl_telemetry"]
                a={k:v for k,v in a.items() if k!="crawl_telemetry"}
                if self.pool.phase=="crawl" and (op=="slot_done" or (op=="control" and a.get("action")=="pulse")):
                    self.telemetry.observe(physical,sample)
            if op=="slot_done":
                # A physical worker may finish once its own leases are durable.
                # Coordinator publication still requires the global terminal state.
                if self.pool.worker_open(slot):
                    raise ValueError("worker has unfinished leases")
                self.finished.add(slot)
                return {"done":True}
            if slot in self.finished:raise ValueError("slot already finished")
            if self.draining and op=="claim":return {"claimed":None,"drained":False,"wave_draining":True}
            if self.draining and op=="exchange":a={**a,"slots":0}
            result=self.pool.dispatch(slot,rid,op,a)
            if self.draining and isinstance(result,dict):result={**result,"wave_draining":True}
            return result
    def terminal(self):
        state=self.pool.status()
        return not any(state.get(k,0) for k in ("pending","retry","running","local_done"))
    def retire(self,slot,generation,reason):
        with self.lock:
            if self.active.get(slot)==physical_id(slot,generation) and slot not in self.finished and not self.terminal():
                self._revoke(slot,reason)
    def reap(self,now=None):
        now=time.monotonic() if now is None else now
        with self.lock:
            for slot,physical in list(self.active.items()):
                if slot not in self.finished and now-self.last[physical]>=self.offline_seconds:
                    self._revoke(slot,"heartbeat timeout")
    def snapshot(self):
        with self.lock:return {"active":dict(self.active),"history":list(self.history),"revoked":list(self.revoked),"finished":sorted(self.finished),"peak_admitted":self.peak,"crawl_telemetry":self.telemetry.snapshot(self.history,self.active,self.finished)}

class Coordinator:
    def __init__(self,pool,phase,run,attempt):
        self.registry=Registry(pool,offline_seconds=180);self.prefix,self.scope=context(phase,run,attempt)
        self.node=Peer(0,self.scope,Path(tempfile.mkdtemp(prefix="fr-replace-server-")),self.registry.dispatch)
        self.stop=threading.Event();self.thread=None
    def start(self):
        publish_signal(self.prefix,0,self.node.dir)
        self.thread=threading.Thread(target=self._signals,daemon=True);self.thread.start()
    def _signals(self):
        loaded=set()
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            while not self.stop.is_set():
                try:
                    rows=artifact("list",self.prefix,".") or []
                    ids=set()
                    start=self.prefix+"-signal-"
                    for row in rows:
                        name=row["name"]
                        if name.startswith(start) and name[len(start):].isdigit():
                            i=int(name[len(start):])
                            if 1<=i<=self.node.max_peer:ids.add(i)
                    pending={ex.submit(recover_signal,self.prefix,i,self.node.dir):i for i in ids-loaded}
                    for f in concurrent.futures.as_completed(pending):
                        try:
                            if f.result():loaded.add(pending[f])
                        except Exception as exc:print("SIGNAL_RETRY",pending[f],type(exc).__name__,flush=True)
                    self.node.load_peers()
                except Exception as exc:print("SIGNAL_LIST_RETRY",type(exc).__name__,flush=True)
                self.stop.wait(3)
    def close(self):
        self.stop.set()
        if self.thread:self.thread.join(timeout=3)
        self.node.close()

class Worker:
    def __init__(self,phase,run,attempt,slot,generation):
        self.slot=slot;self.generation=generation;self.physical=physical_id(slot,generation)
        self.prefix,self.scope=context(phase,run,attempt)
        self.run=str(run);self.attempt=int(attempt);self.node=None
        self.pending={};self.lock=threading.RLock();self.rtt=None
    def connect(self):
        if pool_empty(self.prefix):return False
        if pool_draining(self.prefix):raise RuntimeError("Wave stopped for whole-pool restart")
        self.node=Peer(self.physical,self.scope,Path(tempfile.mkdtemp(prefix="fr-replace-worker-")))
        publish_signal(self.prefix,self.physical,self.node.dir)
        recovery=int(os.getenv("GITHUB_RUN_ATTEMPT","1"))>1 or int(os.getenv("FR_CRAWL_WAVE" if self.prefix.startswith("fr-runner-pool-crawl-") else "FR_DB_WAVE","0"))>0
        deadline=time.monotonic()+(900 if recovery else 60)
        while time.monotonic()<deadline:
            try:
                if recover_signal(self.prefix,0,self.node.dir):break
            except (OSError,RuntimeError,subprocess.TimeoutExpired):pass
            time.sleep(2)
        else:
            if pool_empty(self.prefix):return False
            raise TimeoutError("coordinator signal unavailable")
        self.node.load_peers()
        proofs=[];rtts=[]
        for i in range(3):
            nonce=uuid.uuid4().hex;before=time.monotonic()
            reply=self.node.call("slot_probe",{"nonce":nonce},timeout=20 if i==0 else 6)
            if reply.get("terminal"):return False
            if reply.get("wave_draining"):raise RuntimeError("Wave stopped for whole-pool restart")
            if reply["nonce"]!=nonce or not self.node.direct_live(0):raise ValueError("not direct")
            proofs.append(reply["proof"]);rtts.append((time.monotonic()-before)*1000)
        # Use the latter two probes for ranking/diagnostics; the first includes discovery.
        self.rtt=min(rtts[1:])
        a=self.node.call("slot_confirm",{"proofs":proofs,"rtt_ms":self.rtt},timeout=8)
        if a.get("terminal"):return False
        if a.get("wave_draining"):raise RuntimeError("Wave stopped for whole-pool restart")
        if a!={"slot":self.slot,"generation":self.generation,"admitted":True}:raise ValueError("wrong admission")
        return True
    def post(self,op,a):
        payload={**a,"pool_run_id":self.run,"pool_attempt":self.attempt}
        key=json.dumps([op,payload],sort_keys=True,separators=(",",":"))
        request=payload.get("request_id")
        stable=uuid.uuid5(uuid.NAMESPACE_URL,f"{self.scope}:{self.physical}:{op}:{request}").bytes if request else uuid.uuid4().bytes
        with self.lock:
            rid=self.pending.setdefault(key,stable)
            try:
                out=self.node.call(op,payload,timeout=10,rid=rid)
                self.pending.pop(key,None);return out
            except (TimeoutError,OSError) as exc:
                raise RPCTransientError(f"slot {self.slot} generation {self.generation}: {type(exc).__name__}") from exc
    def close(self):
        if self.node:self.node.close()
