"""Verified indexes are shared; only a claimed shop's Raw and prior State are read."""
from collections import OrderedDict
import hashlib
import json
import os
import threading
from pathlib import Path
import requests
from huggingface_hub import hf_hub_download
from hf_index import RemoteRange,digest,read_index
from state_pack import read_index as read_state_index
from raw_store_input import manifest_tasks,evidence_paths

MAX_RANGE_CACHE_BYTES = 64 * 1024 * 1024

def roster_digest(ids):
    values=sorted(ids)
    return {"stores":len(values),"sha256":hashlib.sha256(json.dumps(values,separators=(",",":"),ensure_ascii=False).encode()).hexdigest()}

def checked_index(repo,item,token):
    path=Path(hf_hub_download(repo,item["path"],repo_type="dataset",token=token))
    if path.stat().st_size!=item["bytes"] or digest(path)!=item["sha256"]:
        raise ValueError("Index size or checksum mismatch")
    return path

def load_raw_index(plan,batch,receipt):
    token=os.environ.get("HF_TOKEN")
    fmt=receipt.get("format")
    if fmt=="foodradar-raw-index-v2":
        if receipt.get("batch_id")!=batch:
            raise ValueError("Direct Raw index batch mismatch")
        with checked_index(plan["repo"],receipt["index"],token).open("rb") as source:
            obj=read_index(source)
        if obj["batch_id"]!=batch or roster_digest(obj["stores"])!=plan["source_rosters"][batch]:
            raise ValueError("Direct Raw index roster mismatch")
        manifest=json.loads(checked_index(plan["repo"],receipt["manifest"],token).read_text())
        if (manifest.get("batch_id")!=batch or manifest.get("format")!="foodradar-immutable-http-body-v2"
                or manifest.get("archive_path")!=receipt["frames"]["path"]
                or manifest.get("frames_sha256")!=receipt["frames"]["sha256"]
                or manifest.get("index_path")!=receipt["index"]["path"]
                or manifest.get("index_sha256")!=receipt["index"]["sha256"]):
            raise ValueError("Direct Raw manifest provenance mismatch")
        tasks,_=manifest_tasks(manifest)
        if set(tasks)!=set(obj["stores"]):
            raise ValueError("Manifest and direct Raw index roster mismatch")
        indexed={}
        for group in [*obj["stores"].values(),obj["non_db_responses"]]:
            for name,entry in group.items():
                if name in indexed:
                    raise ValueError("Duplicate Raw index member")
                indexed[name]=entry[4]
        if indexed!=manifest["responses"]:
            raise ValueError("Raw index and manifest response checksums differ")
        for sid,task in tasks.items():
            paths={name for row in task["captures"] for name in evidence_paths(row)}
            if not paths.issubset(obj["stores"][sid]):
                raise ValueError("Store evidence is missing from direct Raw index")
            task["batch_id"]=batch
            task["responses"]={name:obj["stores"][sid][name] for name in sorted(paths)}
        return tasks
    if (receipt.get("source_run")!=plan["source_run_id"] or receipt.get("batch_id")!=batch
        or not receipt.get("published") or fmt!="frt-raw-stage-receipt-v1"):
        raise ValueError("Raw stage provenance mismatch")
    with checked_index(plan["repo"],receipt["index"],token).open("rb") as source:
        obj=read_index(source)
    if (obj["batch_id"]!=batch or obj["archive_sha256"]!=receipt["raw_sha256"]
        or roster_digest(obj["stores"])!=plan["source_rosters"][batch]):
        raise ValueError("Raw index roster mismatch")
    return obj["stores"]

def load_inputs(plan):
    indices={batch:load_raw_index(plan,batch,plan["staged"][batch])
             for batch in plan["selected_batches"]}
    previous=plan.get("previous")
    old=None
    if previous:
        item=previous["state"]["index"]
        old=read_state_index(checked_index(plan["repo"],item,os.environ.get("HF_TOKEN")).read_bytes())
        if roster_digest(old)!=plan["source_rosters"]["prior"]:
            raise ValueError("Historical roster changed")
    return indices,old

def cached_ranges(reader,spans,*,gap=16384,max_span=8*1024*1024):
    groups=[]
    for start,size in sorted(set(spans)):
        if start<0 or size<=0:raise ValueError("Invalid evidence frame")
        end=start+size
        if groups and start<=groups[-1][1]+gap and end-groups[-1][0]<=max_span:
            groups[-1][1]=max(end,groups[-1][1])
        else:groups.append([start,end])
    blocks=[(a,b,reader(a,b-a)) for a,b in groups]
    def read(a,n):
        for start,end,data in blocks:
            if start<=a and a+n<=end:return data[a-start:a-start+n]
        raise ValueError("Unclaimed evidence range")
    return read

class StoreInput:
    def __init__(self,plan,indices,old):
        self.plan,self.indices,self.old=plan,indices,old
        self.local=threading.local()
        self._cache=OrderedDict()
        self._cache_bytes=0
        self._cache_lock=threading.Lock()
    def reader(self,path):
        if not hasattr(self.local,"session"):
            self.local.session=requests.Session()
        raw_reader=RemoteRange(self.plan["repo"],path,os.environ.get("HF_TOKEN"),self.local.session)
        def cached(offset,size):
            key=(path,offset,size)
            with self._cache_lock:
                if key in self._cache:
                    self._cache.move_to_end(key)
                    return self._cache[key]
            data=raw_reader(offset,size)
            if size<=MAX_RANGE_CACHE_BYTES:
                with self._cache_lock:
                    if key not in self._cache:
                        while self._cache and self._cache_bytes+size>MAX_RANGE_CACHE_BYTES:
                            _,evicted=self._cache.popitem(last=False)
                            self._cache_bytes-=len(evicted)
                        self._cache[key]=data
                        self._cache_bytes+=size
            return data
        return cached
    def raw(self,sid,batch):
        task=self.indices[batch].get(sid)
        if task is None or not task["captures"]:return None
        spans=[tuple(v[:2]) for v in task["responses"].values()]
        return cached_ranges(self.reader(self.plan["staged"][batch]["frames"]["path"]),spans)
    def history(self,sid):
        from state_pack import load_shop
        if self.old is None or sid not in self.old:return None
        return load_shop(sid,self.old,self.reader(self.plan["previous"]["state"]["pack"]["path"]))
