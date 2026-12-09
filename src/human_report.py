"""人工閱讀報告，不改變工作池協定或任何資料檔。"""
import os

def enabled():
    return os.environ.get("GITHUB_REPOSITORY") in ("fafagoback/FoodRadar", "fafagoback/FoodRadar-TW")

def diagnostic(raw, message=None, *, group=None):
    if not enabled():
        print(raw, flush=True)
        return
    if group:
        # One Actions group for the entire periodic report; never nest groups.
        print("\n".join((f"::group::{group}", message or "", raw, "::endgroup::")), flush=True)
        return
    if message:
        print(message, flush=True)
    print("\n".join(("::group::機器診斷資料（需要時展開）", raw, "::endgroup::")), flush=True)

def summary(text, *, force=False):
    if not force and not enabled():
        return
    path = os.getenv("GITHUB_STEP_SUMMARY")
    if path:
        try:
            with open(path, "a", encoding="utf-8") as stream:
                stream.write(text + "\n\n")
        except OSError:
            print("無法寫入執行摘要，不影響工作成果。", flush=True)

def processed_count(phase,status):
    return sum(status.get(k,0) for k in ("completed","failed","local_done"))

def pool_report(phase,status,total,active,workers,elapsed,initial_done,prior_done=None,prior_seconds=None,outcomes=None):
    ok=status.get("completed",0)
    failed=status.get("failed",0)
    done=processed_count(phase,status)
    remaining=max(0,total-done)
    rate=max(0,done-initial_done)*60/elapsed if elapsed>0 else 0
    recent=max(0,done-prior_done)*60/prior_seconds if prior_done is not None and prior_seconds and prior_seconds>0 else None
    estimate=recent if recent is not None else rate
    eta="已處理完畢" if not remaining else ("尚無法估算" if estimate<=0 else f"約 {remaining/estimate/60:.1f} 小時")
    clock=f"{int(elapsed)//3600:02d}:{int(elapsed)//60%60:02d}:{int(elapsed)%60:02d}"
    label="爬蟲" if phase=="crawl" else "資料庫處理"
    recent_text="統計中" if recent is None else f"{recent:,.1f} 家／分鐘"
    if phase in ("crawl","db"):
        local=status.get("local_done",0)
        if not remaining and local:
            eta="本機處理已完成，等待成果提交"
        outcome_text=(f"已確認爬取成功 {outcomes['success']:,} 家｜爬取失敗紀錄 {outcomes['failed_capture']:,} 家｜結果待確認 {outcomes['unknown']:,} 家\n" if phase=="crawl" and outcomes is not None else "")
        return (f"【{label}工作池報告】已執行 {clock}｜在線工作機 {active}/{workers} 台\n"
                f"總任務 {total:,} 家｜已處理 {done:,} 家（{(100*done/total if total else 0):.2f}%）｜已提交 {ok:,} 家｜最終失敗 {failed:,} 家\n"
                f"等待 {status.get('pending',0):,} 家｜處理中 {status.get('running',0):,} 家｜待重試 {status.get('retry',0):,} 家｜本機完成待提交 {local:,} 家\n"
                f"{outcome_text}本次平均{label}處理速度 {rate:,.1f} 家／分鐘｜最近一段處理速度 {recent_text}｜預估剩餘處理 {eta}\n"
                "已處理包含本機成果及最終失敗；發布仍以已提交成果與原有完整性驗證為準。")
    return (f"【{label}工作池報告】已執行 {clock}｜在線工作機 {active}/{workers} 台\n"
            f"總任務 {total:,} 家｜成功 {ok:,} 家｜最終失敗 {failed:,} 家｜已結案 {(100*done/total if total else 0):.2f}%\n"
            f"等待 {status.get('pending',0):,} 家｜處理中 {status.get('running',0):,} 家｜待重試 {status.get('retry',0):,} 家｜本機完成待確認 {status.get('local_done',0):,} 家\n"
            f"本次平均結案速度 {rate:,.1f} 家／分鐘｜最近一段結案速度 {recent_text}｜預估剩餘 {eta}")
