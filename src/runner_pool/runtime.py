"""Compatible RPC adapter; explicit local SQLite or direct Runner transport.

A job must opt into FR_QUEUE_BACKEND=runner. No fallback to Supabase.
Local files are job-local copies; only the coordinator mutates the live pool.
"""
import atexit,concurrent.futures,json,os,subprocess,tempfile,threading,time,uuid
from pathlib import Path
from oidc_rpc import RPCTransientError
from .storage import Pool

ROOT=Path(__file__).resolve().parents[2]
HELPER=ROOT/".github/actions/fr-dynamic-crawl/artifact.cjs"

def artifact(op,name,path):
    p=subprocess.run(["node",str(HELPER),op,name,str(path)],capture_output=True,text=True,timeout=120)
    if p.returncode:raise RuntimeError("Runner pool signaling Artifact operation failed")
    for line in reversed(p.stdout.splitlines()):
        if line.startswith("FR_ARTIFACT_RESULT="):
            return json.loads(line.split("=",1)[1])
    raise RuntimeError("Missing runner pool Artifact receipt")

def context(phase,run,attempt):
    actual=os.environ["GITHUB_RUN_ID"]
    revision=os.environ.get("GITHUB_SHA","")
    workflow_attempt=int(os.environ.get("GITHUB_RUN_ATTEMPT","1"))
    wave=int(os.environ.get("FR_CRAWL_WAVE" if phase=="crawl" else "FR_DB_WAVE","0"))
    prefix=f"fr-runner-pool-{phase}-a{workflow_attempt}-w{wave}"
    scope=f"{os.environ['GITHUB_REPOSITORY']}:{actual}:{revision}:{phase}:{run}:{attempt}:{workflow_attempt}:{wave}"
    return prefix,scope

def recover_signal(prefix,peer,directory):
    target=Path(directory)/"peers"/f"{peer}.json"
    if target.exists():return True
    with tempfile.TemporaryDirectory() as tmp:
        if artifact("recover",f"{prefix}-signal-{peer}",tmp) is None:return False
        src=Path(tmp)/"endpoint.json"
        doc=json.loads(src.read_text())
        if int(doc["id"])!=peer:raise ValueError("Unexpected signaling peer")
        temp=target.with_suffix(".tmp")
        temp.write_bytes(src.read_bytes());temp.replace(target)
    return True

def publish_signal(prefix,peer,directory):
    directory=Path(directory)
    with tempfile.TemporaryDirectory() as tmp:
        p=Path(tmp)/"endpoint.json";p.write_bytes((directory/"endpoint.json").read_bytes())
        result=artifact("upload",f"{prefix}-signal-{peer}",tmp)
        if not result or not result.get("id"):raise RuntimeError("Signal upload not durable")

class RunnerRpcClient:
    def __init__(self,phase,run,attempt):
        self.phase,self.run,self.attempt=phase,str(run),int(attempt)
        self.lock=threading.RLock()
        self.calls=self.rate_limits=0
        self.retry_seconds=self.http_seconds=0.
        self.token=None;self.token_until=0.;self.http=None
        self.local=None;self.node=None
        self.crawl_telemetry=None
        self.wave_draining=False;self.replacement=None;self.peer=0;self.signal_uploaded=False;self.closed=False;self.pending={};self.connected=False;self.stop=threading.Event();self.signal_thread=None;self.rpc_ready=False
        atexit.register(self.close)
        local=os.getenv("FR_RUNNER_POOL_FILE")
        if local:
            p=Path(local)
            if not p.is_file() and os.getenv("FR_RUNNER_POOL_CREATE")!="1":
                raise FileNotFoundError("Required runner pool snapshot missing: "+str(p))
            p.parent.mkdir(parents=True,exist_ok=True)
            self.local=Pool(p,self.run,self.attempt,phase)
        else:
            self.peer=int(os.environ["FR_RUNNER_POOL_WORKER"])
            if not 1<=self.peer<=15:raise ValueError("Invalid runner worker number")
            self.prefix,self.scope=context(phase,self.run,self.attempt)
            self.directory=Path(tempfile.mkdtemp(prefix=f"fr-pool-{phase}-{self.peer}-"))
            if os.getenv("FR_RUNNER_POOL_REPLACEMENT")=="1":
                from .replacement import Worker
                generation=int(os.environ["FR_RUNNER_POOL_GENERATION"])
                self.replacement=Worker(phase,self.run,self.attempt,self.peer,generation)
    def connect(self):
        if self.replacement is not None:
            if self.connected:return
            try:
                ready=self.replacement.connect()
            except (TimeoutError,OSError,RuntimeError,ValueError,subprocess.TimeoutExpired) as exc:
                from .replacement import pool_empty,pool_draining
                if pool_empty(self.prefix):
                    print("RUNNER_POOL_EMPTY_NO_WORK",flush=True);raise SystemExit(0)
                if pool_draining(self.prefix):
                    raise RuntimeError("RUNNER_POOL_WAVE_STOPPED: whole-pool restart, not completion") from exc
                # Initial admission failure is a real failed Job, not a retry in this Runner.
                raise RuntimeError(f"Runner initial connection failed: {exc}") from exc
            if not ready:
                print("RUNNER_POOL_EMPTY_NO_WORK",flush=True);raise SystemExit(0)
            self.node=self.replacement.node;self.connected=self.rpc_ready=True
            print("RUNNER_POOL_ADMITTED="+json.dumps({"peer":self.peer,"generation":self.replacement.generation,"rtt_ms":self.replacement.rtt}),flush=True)
            return
        from .network import Peer
        if self.node is None:
            self.node=Peer(self.peer,self.scope,self.directory)
        deadline=time.monotonic()+600
        while not self.signal_uploaded:
            try:
                publish_signal(self.prefix,self.peer,self.directory)
                self.signal_uploaded=True
            except (OSError,RuntimeError,subprocess.TimeoutExpired):
                if time.monotonic()>=deadline:raise TimeoutError("Runner pool signal upload failed")
                time.sleep(3)
        if not self.connected:
            while True:
                try:
                    if recover_signal(self.prefix,0,self.directory):break
                except (OSError,RuntimeError,subprocess.TimeoutExpired):pass
                if time.monotonic()>=deadline:raise TimeoutError("Runner pool server signal missing")
                time.sleep(3)
            self.connected=True
            # Exchange the other public endpoints once. Any of these existing
            # Runners may relay encrypted traffic if a direct pair is blocked.
            self.signal_thread=threading.Thread(target=self.discover_relays,daemon=True)
            self.signal_thread.start()
    def discover_relays(self):
        missing=set(range(1,int(os.getenv("FR_RUNNER_POOL_WORKERS","15"))+1))-{self.peer}
        end=time.monotonic()+1200
        # Usually there is one roster Artifact, published by the coordinator.
        # If one Runner never starts, fall back to the available peer signals.
        start=time.monotonic()
        while missing and not self.stop.is_set() and time.monotonic()<end:
            try:
                with tempfile.TemporaryDirectory() as tmp:
                    if artifact("recover",self.prefix+"-roster",tmp):
                        for i in list(missing):
                            src=Path(tmp)/f"{i}.json"
                            if not src.is_file():continue
                            target=self.directory/"peers"/f"{i}.json"
                            temp=target.with_suffix(".tmp")
                            temp.write_bytes(src.read_bytes());temp.replace(target)
                            missing.discard(i)
            except Exception:pass
            if not missing:return
            if time.monotonic()-start>=20:
                # A bounded sequential fallback in a daemon thread, not a
                # non-daemon executor that can keep a canceled Runner alive.
                for i in list(missing):
                    if self.stop.is_set():return
                    try:
                        if recover_signal(self.prefix,i,self.directory):missing.discard(i)
                    except Exception:pass
            self.stop.wait(10)
    def post(self,op,args,*,sleep_fn=time.sleep,rand_fn=None):
        # Stable logical request IDs from existing claim methods survive retries.
        # Every other call obtains an independent wire ID; the transport retains it
        # throughout retransmission.
        payload={**args,"pool_run_id":self.run,"pool_attempt":self.attempt}
        request=payload.get("request_id")
        started=time.monotonic()
        with self.lock:
            # Retain a timed-out request across caller retries. A new claim or
            # publish must not silently consume another set of leases.
            signature=json.dumps([op,{k:v for k,v in payload.items() if k!="request_id"}],sort_keys=True,separators=(",",":"))
            previous=self.pending.get(signature)
            if previous:
                rid,payload=previous
            else:
                rid=uuid.uuid5(uuid.NAMESPACE_URL,f"{self.phase}:{self.run}:{self.attempt}:{self.peer}:{op}:{request}") if request else uuid.uuid4()
                # Keep the original logical request signature and retransmission payload.
                # Only existing replacement-mode heartbeat / completion messages carry metrics.
                if self.replacement is not None and self.crawl_telemetry is not None and (op=="slot_done" or (op=="control" and payload.get("action")=="pulse")):
                    try:
                        from runner_pool.telemetry import worker_sample
                        payload={**payload,"crawl_telemetry":worker_sample(self.crawl_telemetry())}
                    except Exception:
                        pass  # diagnostics never block a task
            self.calls+=1
            try:
                if self.local is not None:
                    return self.local.dispatch(0,rid.hex,op,payload)
                self.connect()
                before=self.node.retries
                try:
                    if not self.rpc_ready:
                        self.node.call("hello",{"pool_run_id":self.run,"pool_attempt":self.attempt},timeout=20)
                        print("RUNNER_POOL_ROUTE_READY="+json.dumps({"peer":self.peer,"direct":self.node.direct_live(0),"relay_received":self.node.relay_received}),flush=True)
                    result=self.node.call(op,payload,rid=rid.bytes,timeout=15 if self.replacement is not None else 30)
                    self.rpc_ready=True
                    if isinstance(result,dict) and result.get('wave_draining'):self.wave_draining=True
                    self.pending.pop(signature,None)
                    return result
                finally:self.retry_seconds+=max(0,self.node.retries-before)*.25
            except (TimeoutError,OSError) as exc:
                self.pending[signature]=(rid,payload)
                self.rpc_ready=False
                raise RPCTransientError(f"Runner pool {op}: {type(exc).__name__}") from exc
            finally:self.http_seconds+=time.monotonic()-started
    def complete_worker(self):
        if self.replacement is not None and self.connected:
            self.post("slot_done",{})
    def get_token(self):
        raise RuntimeError("Runner pool does not request OIDC RPC tokens")
    def close(self):
        if self.closed:return
        self.closed=True;self.stop.set()
        if self.replacement is not None:self.replacement.close()
        elif self.node:self.node.close()
        if self.local:self.local.db.close()
