"""Diagnostic-only, in-memory per-physical-worker crawler metrics."""
import math
import time

COUNTS=("requests","rate_limit_events","access_403_events","access_401_events")
SECONDS=("cooldown_remaining_seconds","cooldown_elapsed_seconds","interval_seconds")
STALE_SECONDS=30

def worker_sample(snapshot):
    return {**{k:snapshot.get(k,0) for k in COUNTS+SECONDS},
            "access_stopped":bool(snapshot.get("access_stopped",False)),
            "sample_at":time.monotonic()}

class Telemetry:
    # Registry owns the existing lock; no extra locks, I/O or task DB access.
    def __init__(self):
        self.samples={}

    def observe(self,physical,sample,now=None):
        if not isinstance(sample,dict):return
        try:
            clean={}
            for k in COUNTS:
                v=sample[k]
                if type(v) is not int or not 0<=v<=10**12:return
                clean[k]=v
            for k in SECONDS+("sample_at",):
                v=sample[k]
                if type(v) not in (int,float) or not math.isfinite(v) or v<0:return
                clean[k]=float(v)
            if type(sample["access_stopped"]) is not bool:return
            clean["access_stopped"]=sample["access_stopped"]
            prior=self.samples.get(physical)
            if prior and clean["sample_at"]<=prior["sample_at"]:return
            if prior and any(clean[k]<prior[k] for k in COUNTS):return
            clean["received_at"]=time.monotonic() if now is None else now
            self.samples[physical]=clean
        except (KeyError,TypeError,ValueError,OverflowError):
            return

    def snapshot(self,history,active,finished,now=None):
        now=time.monotonic() if now is None else now
        rows=[]
        for item in history:
            slot,gen,physical=(item[k] for k in ("slot","generation","physical"))
            sample=self.samples.get(physical)
            current=active.get(slot)==physical
            row={"slot":slot,"generation":gen,"physical":physical,"current":current}
            if sample is None:
                row["state"]="已結束／無回報" if current and slot in finished else ("未知" if current else "已離線／無回報")
            else:
                age=max(0.,now-sample["received_at"])
                remaining=max(0.,sample["cooldown_remaining_seconds"]-age)
                row.update({k:sample[k] for k in COUNTS+SECONDS})
                row.update(age_seconds=round(age,1),cooldown_remaining_seconds=round(remaining,1))
                if current and slot in finished:state="已結束"
                elif not current:state="已離線／已替補"
                elif age>STALE_SECONDS:state="未知（心跳過期）"
                elif sample["access_stopped"]:state="已停止存取"
                elif remaining>0:state="冷卻中"
                elif sample["interval_seconds"]>0.18 and sample["rate_limit_events"]:state="降速中"
                elif sample["rate_limit_events"]:state="已恢復"
                else:state="正常"
                row["state"]=state
            rows.append(row)
        return rows

def abnormal_rows(rows):
    """Only workers with an error, limit, replacement or unknown state."""
    return [r for r in rows if r["state"] not in ("正常", "已結束")
            or any(r.get(k,0) for k in ("rate_limit_events","access_403_events","access_401_events"))]

def format_report(rows,workers):
    reported=[r for r in rows if "requests" in r]
    affected=[r for r in reported if r["rate_limit_events"]]
    denied=[r for r in reported if r["access_403_events"] or r["access_401_events"]]
    cool=[r for r in rows if r["state"]=="冷卻中"]
    known=sum(r["current"] and not r["state"].startswith("未知") and "requests" in r for r in rows)
    label=lambda r:f"{r['slot']:02d}（第{r['generation']}台）"
    lines=[f"【爬蟲限流報告】本工作池累計（包含替補）｜目前有回報 {known}/{workers} 台",
           f"遭遇 429：{len(affected)} 台實體工作機／{len(rows)} 台曾連線｜累計 {sum(r['rate_limit_events'] for r in affected):,} 次（HTTP 或應用代碼）｜目前冷卻 {len(cool)} 台",
           f"遭遇 403：{sum(bool(r['access_403_events']) for r in denied)} 台／{sum(r['access_403_events'] for r in denied):,} 次｜401：{sum(r['access_401_events'] for r in denied):,} 次｜API 請求 {sum(r['requests'] for r in reported):,} 次"]
    lines.append(f"累計冷卻時間：{sum(r['cooldown_elapsed_seconds'] for r in reported):,.1f} 秒｜累計替補 {sum(r['generation']>1 for r in rows)} 台")
    abnormal=abnormal_rows(rows)
    if not abnormal:lines.append("異常工作機：無")
    for r in abnormal:
        if "requests" not in r:
            lines.append(f"工作機 {label(r)}｜{r['state']}")
        else:
            lines.append(f"工作機 {label(r)}｜API {r['requests']:,} 次｜429 {r['rate_limit_events']:,} 次｜403 {r['access_403_events']:,} 次｜401 {r['access_401_events']:,} 次｜累計冷卻 {r['cooldown_elapsed_seconds']:.1f} 秒｜剩餘冷卻估計 {r['cooldown_remaining_seconds']:.1f} 秒｜{r['state']}")
    missing=sorted(set(range(1,workers+1))-{r["slot"] for r in rows if r["current"]})
    if missing:lines.append("未在線／狀態未知："+ "、".join(f"{s:02d}" for s in missing))
    return "\n".join(lines)
