"""Run-scoped encrypted UDP RPC with multi-STUN ICE-style candidates and Runner-only relay.

The relay can forward only opaque authenticated worker<->coordinator datagrams.
No external service carries a task payload; external STUN supplies endpoints only.
"""
import base64,json,os,socket,struct,subprocess,threading,time,uuid,zlib
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey,X25519PublicKey
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.hazmat.primitives import hashes,serialization
from cryptography.exceptions import InvalidTag

CHUNK=850
LIMIT=4*1024*1024
COOKIE=0x2112a442
STUN=(("stun.l.google.com",19302),("stun.cloudflare.com",3478),("stun.nextcloud.com",3478))
def atomic(path,data):
    path=Path(path);tmp=path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data));tmp.replace(path)

def stun(sock):
    endpoints=set();servers=set()
    for host,port in STUN:
        try:
            addr=socket.getaddrinfo(host,port,socket.AF_INET,socket.SOCK_DGRAM)[0][4]
            tx=os.urandom(12)
            sock.sendto(struct.pack("!HHI",1,0,COOKIE)+tx,addr)
            end=time.monotonic()+1.2
            while time.monotonic()<end:
                sock.settimeout(max(.01,end-time.monotonic()))
                data,src=sock.recvfrom(2048)
                if src!=addr or len(data)<20 or data[8:20]!=tx:continue
                i=20;found=False
                while i+4<=len(data):
                    typ,n=struct.unpack("!HH",data[i:i+4]);a=data[i+4:i+4+n]
                    if typ in (1,0x20) and len(a)>=8 and a[1]==1:
                        p=struct.unpack("!H",a[2:4])[0];ip=struct.unpack("!I",a[4:8])[0]
                        if typ==0x20:p^=COOKIE>>16;ip^=COOKIE
                        endpoints.add((socket.inet_ntoa(struct.pack("!I",ip)),p))
                        servers.add(addr);found=True;break
                    i+=4+((n+3)//4)*4
                if found:break
        except OSError:continue
    if not endpoints:raise RuntimeError("STUN discovery failed")
    print("RUNNER_POOL_STUN="+json.dumps({"public_candidates":len(endpoints),"stun_services":len(servers)}),flush=True)
    try:
        ifaces=json.loads(subprocess.check_output(["ip","-j","-4","addr","show","scope","global"],timeout=3))
        for iface in ifaces:
            for a in iface.get("addr_info",[]):
                if a.get("scope")=="global" and a.get("local"):
                    endpoints.add((a["local"],sock.getsockname()[1]))
    except (OSError,ValueError,subprocess.SubprocessError):pass
    return sorted(endpoints),sorted(servers)

class Peer:
    def __init__(self,ident,scope,directory,dispatch=None,drop=0):
        self.ident,self.scope,self.dir=int(ident),scope,Path(directory)
        self.dir.mkdir(parents=True,exist_ok=True);(self.dir/"peers").mkdir(exist_ok=True)
        self.dispatch=dispatch;self.drop=drop;self.running=True
        self.max_peer=int(os.getenv("FR_RUNNER_POOL_CANDIDATES","15"))
        if not 1<=self.max_peer<=256:raise ValueError("invalid candidate count")
        self.direct_only=os.getenv("FR_RUNNER_POOL_DIRECT_ONLY")=="1"
        self.sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,4*1024*1024)
        self.sock.bind(("0.0.0.0",int(os.getenv("FR_RUNNER_POOL_PORT","45873"))))
        self.endpoints,self.stun_addrs=stun(self.sock)
        self.sock.settimeout(.1)
        self.secret=X25519PrivateKey.generate()
        pub=self.secret.public_key().public_bytes(serialization.Encoding.Raw,serialization.PublicFormat.Raw)
        self.keys={};self.candidates={};self.direct={};self.parts={};self.waiting={};self.lock=threading.RLock()
        self.calls=self.retries=self.relay_sent=self.relay_forwarded=self.relay_received=0
        self.route_counter=0;self.last_rx={};self.last_rpc={}
        self.dispatch_pool=ThreadPoolExecutor(max_workers=2) if dispatch is not None else None
        self.inflight=set()
        atomic(self.dir/"endpoint.json",{"id":self.ident,"scope":scope,"endpoints":self.endpoints,"key":base64.b64encode(pub).decode()})
        self.thread=threading.Thread(target=self.loop,daemon=True);self.thread.start()
    def load_peers(self):
        for p in (self.dir/"peers").glob("*.json"):
            try:
                d=json.loads(p.read_text());i=int(d["id"])
                if i==self.ident or not 0<=i<=self.max_peer or d["scope"]!=self.scope or i in self.keys:continue
                shared=self.secret.exchange(X25519PublicKey.from_public_bytes(base64.b64decode(d["key"],validate=True)))
                info=f"FR-runner-pool-v2:{self.scope}:{min(i,self.ident)}:{max(i,self.ident)}".encode()
                k=HKDF(algorithm=hashes.SHA256(),length=64,salt=None,info=info).derive(shared)
                candidates=[]
                for host,port in d.get("endpoints",[]):
                    socket.inet_aton(host)
                    if 1<=int(port)<=65535:candidates.append((host,int(port)))
                if not candidates or len(candidates)>12:continue
                with self.lock:
                    self.candidates[i]=list(dict.fromkeys(candidates))
                    self.keys[i]=(ChaCha20Poly1305(k[:32] if self.ident<i else k[32:]),ChaCha20Poly1305(k[32:] if self.ident<i else k[:32]))
            except (ValueError,KeyError,OSError,TypeError):continue
    def packet(self,i,plain):
        nonce=os.urandom(12);header=struct.pack("!2sH",b"RP",self.ident)+nonce
        return header+self.keys[i][0].encrypt(nonce,plain,header)
    def direct_live(self,i):
        found=self.direct.get(i)
        return found is not None and time.monotonic()-found[1]<4
    def wire(self,i,packet,verified_only=False,probe=False):
        if verified_only and not self.direct_live(i):return False
        targets=[]
        if self.direct_live(i):targets.append(self.direct[i][0])
        if probe or not targets:targets.extend(self.candidates.get(i,[]))
        targets=list(dict.fromkeys(targets))
        for addr in targets:
            try:self.sock.sendto(packet,addr)
            except OSError:pass
        return bool(targets)
    def relays(self,target):
        available=[i for i in self.keys if i not in (0,target,self.ident) and self.direct_live(i)]
        if not available:return []
        self.route_counter=(self.route_counter+1)%len(available)
        return (available[self.route_counter:]+available[:self.route_counter])[:3]
    def send(self,i,kind,rid,payload,via=None,allow_relay=True,force_relay=False):
        with self.lock:
            if i not in self.keys:return
            data=zlib.compress(payload,1);n=max(1,(len(data)+CHUNK-1)//CHUNK)
            if len(data)>LIMIT or n>65535:raise ValueError("RPC message too large")
            routes=[via] if via is not None and via in self.keys else []
            if not self.direct_only and allow_relay and kind in (1,2) and (force_relay or not self.direct_live(i)) and not routes:
                routes=self.relays(i)
            for part in range(n):
                plain=struct.pack("!B16sHH",kind,rid,part,n)+data[part*CHUNK:(part+1)*CHUNK]
                packet=self.packet(i,plain)
                self.wire(i,packet,probe=kind==0 or force_relay)
                for r in routes:
                    if self.wire(r,self.packet(r,struct.pack("!BH",3,i)+packet),verified_only=True):
                        self.relay_sent+=1
    def receive(self,data,addr,via=None):
        if len(data)<33 or data[:2]!=b"RP":return
        i=struct.unpack("!H",data[2:4])[0]
        if i not in self.keys:return
        try:plain=self.keys[i][1].decrypt(data[4:16],data[16:],data[:16])
        except InvalidTag:return
        if not plain:return
        now=time.monotonic()
        if via is None:
            self.direct[i]=(addr,now)
            self.last_rx[i]=now
        kind=plain[0]
        if kind in (3,4):
            if self.direct_only:return
            if via is not None or len(plain)<3+33:return
            target=struct.unpack("!H",plain[1:3])[0];inner=plain[3:]
            if inner[:2]!=b"RP":return
            origin=struct.unpack("!H",inner[2:4])[0]
            if kind==3:
                if target not in self.keys or target==self.ident or origin!=i or (i!=0 and target!=0):return
                with self.lock:
                    if self.wire(target,self.packet(target,struct.pack("!BH",4,target)+inner),verified_only=True):
                        self.relay_forwarded+=1
            elif target==self.ident and origin in self.keys and (origin==0 or self.ident==0):
                self.relay_received+=1
                self.receive(inner,None,via=i)
            return
        if len(plain)<21:return
        kind,rid,part,n=struct.unpack("!B16sHH",plain[:21])
        if not 0<=part<n<=LIMIT//CHUNK+1:return
        if kind==0:return
        if self.drop and int.from_bytes(os.urandom(2),"big")/65536<self.drop:return
        key=i,kind,rid
        if key not in self.parts:
            if len(self.parts)>512:return
            self.parts[key]=(now,n,{})
        _,expected,pieces=self.parts[key]
        if expected!=n:return
        pieces[part]=plain[21:]
        if len(pieces)!=n:return
        del self.parts[key]
        try:
            obj=zlib.decompressobj()
            raw=obj.decompress(b"".join(pieces[j] for j in range(n)),LIMIT+1)
            if len(raw)>LIMIT or not obj.eof:return
            msg=json.loads(raw)
        except (ValueError,zlib.error):return
        if kind==1 and self.dispatch is not None:
            with self.lock:
                key=(i,rid)
                if not self.running or key in self.inflight or len(self.inflight)>=128:return
                self.inflight.add(key)
            def handle():
                try:
                    try:reply={"ok":True,"value":self.dispatch(i,rid.hex(),msg["op"],msg["args"])}
                    except Exception as ex:reply={"ok":False,"error":str(ex)[:300]}
                    if self.running:self.send(i,2,rid,json.dumps(reply,separators=(",",":")).encode(),via=via,force_relay=not self.direct_only)
                finally:
                    with self.lock:self.inflight.discard(key)
            self.dispatch_pool.submit(handle)
        elif kind==2:
            with self.lock:
                if rid in self.waiting:
                    event,box=self.waiting[rid]
                    if not box:box.append(msg);self.last_rpc[i]=now;event.set()
    def loop(self):
        last=0;last_stun=0
        while self.running:
            now=time.monotonic()
            if now-last>.5:
                self.load_peers()
                for i in list(self.keys):
                    self.send(i,0,bytes(16),b"",allow_relay=False)
                self.parts={k:v for k,v in self.parts.items() if now-v[0]<20}
                last=now
            if now-last_stun>8:
                for addr in self.stun_addrs:
                    try:self.sock.sendto(struct.pack("!HHI",1,0,COOKIE)+os.urandom(12),addr)
                    except OSError:pass
                last_stun=now
            try:data,addr=self.sock.recvfrom(1500)
            except socket.timeout:continue
            except OSError:break
            try:self.receive(data,addr)
            except (ValueError,KeyError,TypeError,struct.error,OSError):continue
    def call(self,op,args,timeout=60,rid=None):
        rid=rid or uuid.uuid4().bytes
        payload=json.dumps({"op":op,"args":args},separators=(",",":")).encode()
        event=threading.Event();box=[]
        with self.lock:self.waiting[rid]=(event,box);self.calls+=1
        until=time.monotonic()+timeout;delay=.25
        try:
            while time.monotonic()<until:
                self.send(0,1,rid,payload,force_relay=delay>=.35)
                if event.wait(max(0,min(delay,until-time.monotonic()))):
                    if not box[0]["ok"]:raise RuntimeError(box[0]["error"])
                    return box[0]["value"]
                self.retries+=1;delay=min(1.5,delay*1.4)
            print("RUNNER_POOL_RPC_TIMEOUT="+json.dumps({"op":op,"peer":self.ident,"known":sorted(self.keys),"direct":sorted(i for i in self.keys if self.direct_live(i)),"relay_sent":self.relay_sent,"relay_received":self.relay_received,"relay_forwarded":self.relay_forwarded}),flush=True)
            raise TimeoutError(f"runner pool RPC timed out: {op}")
        finally:
            with self.lock:self.waiting.pop(rid,None)
    def close(self):
        self.running=False;self.sock.close();self.thread.join(3)
        if self.dispatch_pool is not None:self.dispatch_pool.shutdown(wait=True,cancel_futures=True)
