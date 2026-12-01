"""Verified indexes are shared; only a claimed shop's Raw and prior State are read."""
import hashlib
import json
import os
import threading
from pathlib import Path
import requests
from huggingface_hub import hf_hub_download
from hf_index import RemoteRange,digest,read_index
from state_pack import read_index as read_state_index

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
    if (receipt.get("source_run")!=plan["source_run_id"] or receipt.get("batch_id")!=batch
        or not receipt.get("published") or receipt.get("format")!="frt-raw-stage-receipt-v1"):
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
    def reader(self,path):
        if not hasattr(self.local,"session"):
            self.local.session=requests.Session()
        return RemoteRange(self.plan["repo"],path,os.environ.get("HF_TOKEN"),self.local.session)
    def raw(self,sid,batch):
        task=self.indices[batch].get(sid)
        if task is None:return None
        spans=[tuple(v[:2]) for v in task["responses"].values()]
        return cached_ranges(self.reader(self.plan["staged"][batch]["frames"]["path"]),spans)
    def history(self,sid):
        from state_pack import load_shop
        if self.old is None or sid not in self.old:return None
        return load_shop(sid,self.old,self.reader(self.plan["previous"]["state"]["pack"]["path"]))
