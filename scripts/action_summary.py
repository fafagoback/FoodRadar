"""FoodRadar GitHub Actions 繁體中文執行摘要：只使用實際工作產物及工作狀態。"""
from __future__ import annotations
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path


def read(path):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None


def latest(pattern):
    files = sorted(Path(".").glob(pattern))
    return read(files[-1]) if files else None


def integer(value):
    try:
        return format(int(value), ",")
    except (ValueError, TypeError):
        return "未取得"


def ratio(ok, total):
    try:
        return f"{100 * int(ok) / int(total):.2f}%" if int(total) else "未取得"
    except (ValueError, TypeError, ZeroDivisionError):
        return "未取得"


def mb(value):
    try:
        return f"{int(value) / 1048576:,.2f} MB"
    except (ValueError, TypeError):
        return "未取得"


def result(value):
    return {"success": "成功", "failure": "失敗", "skipped": "未執行",
            "cancelled": "已取消", "in_progress": "進行中"}.get(value or "", "尚未確認")


def replacement_counts(jobs):
    """Count only real replacement jobs; never count skipped candidates."""
    slots = {}
    for job in jobs:
        match = re.fullmatch(r"(接手(?:[2-9][0-9]*)?\s+)?爬蟲工作機\s+(\d+)\s*/\s*第\s*(\d+)\s*台", job.get("name", ""))
        if not match:
            continue
        recovery, slot, generation = match.groups()
        slot, generation = int(slot), int(generation)
        steps = job.get("steps") or []
        ran = any(s.get("name") in ("動態工作機（失敗即紅叉）", "動態工作機（失敗時自動替補）") and
                  s.get("conclusion") == "success" for s in steps)
        conclusion = job.get("conclusion")
        if conclusion == "success" and any(s.get("conclusion") == "failure" for s in steps):
            conclusion = "failure"
        slots.setdefault((recovery or "", slot), []).append((generation, conclusion, ran))
    failed = recovered = 0
    for attempts in slots.values():
        failed += sum(status == "failure" for _, status, _ in attempts)
        recovered += any(status == "failure" and any(
            later > generation and outcome == "success" and ran
            for later, outcome, ran in attempts)
            for generation, status, _ in attempts)
    return failed, recovered


def crawl_job_counts():
    try:
        repo = os.environ["GITHUB_REPOSITORY"]
        run = os.environ["GITHUB_RUN_ID"]
        attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
        payload = subprocess.check_output(
            ["gh", "api", "--paginate", "--slurp",
             f"repos/{repo}/actions/runs/{run}/attempts/{attempt}/jobs?per_page=100"],
            text=True, timeout=50)
        pages = json.loads(payload)
        return replacement_counts([j for p in pages for j in p["jobs"]])
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return None


def crawl_result(shard, ingest, metrics):
    if ingest != "success":
        return "失敗或尚未通過 Raw 驗證" if ingest == "failure" else "尚未確認"
    if not isinstance(metrics, dict):
        return "Raw 已驗證；本輪抓取統計未取得"
    good, total = metrics.get("verified_stores"), metrics.get("captured_stores")
    if (type(good) is not int or type(total) is not int or total <= 0
            or not 0 <= good <= total or good * 100 < total * 95
            or not (metrics.get("complete") is True or metrics.get("partial_replayable") is True)):
        return "Raw 已驗證；抓取統計不足以確認 95% 門檻"
    if shard == "failure":
        return "抓取及 Raw 驗證成功；部分工作機曾失敗（以實際驗收為準）"
    return "抓取及 Raw 驗證成功"


def capture():
    target = Path("action-reports/metrics")
    target.mkdir(parents=True, exist_ok=True)
    for pattern, name in [
        ("data/*/shard-reconciliation.json", "shard-reconciliation.json"),
        ("data/*/static-public/current.json", "current.json"),
        ("pages-static-source/current.json", "current.json"),
        ("data/*/store-identity-report.json", "store-identity-report.json"),
        ("data/*/direct-db-report.json", "direct-db-report.json"),
    ]:
        matches = sorted(Path(".").glob(pattern))
        if matches:
            shutil.copyfile(matches[-1], target / name)
    print("已整理這次執行實際產生的指標檔案。")


def main(kind):
    if kind == "capture":
        capture()
        return
    rows = []
    messages = []
    def add(label, value):
        if value is None:
            value = "未取得"
        rows.append((label, str(value).replace("|", "／").replace("\n", " ")))
    def catalog(m, prefix):
        if not isinstance(m, dict):
            add(prefix + "資料統計", "未取得有效資料包")
            return
        add("資料批次", m.get("batch"))
        counts = m.get("counts") or {}
        add(prefix + "店家數", integer(counts.get("stores")))
        add(prefix + "商品數", integer(counts.get("products")))
        add(prefix + "資料大小", mb(m.get("bytes")))
        summary = m.get("summary") or {}
        if "newProducts" in summary:
            add("近七日新增商品數", integer(summary["newProducts"]))
        if "promotions" in summary:
            add("促銷商品數", integer(summary["promotions"]))
    config = read(Path(__file__).resolve().parents[1] / "config.json") or {}
    is_frt = config.get("project") == "frt"
    project_name = "FRT" if is_frt else "FoodRadar"
    repo_name = "FoodRadar-TW" if is_frt else "FoodRadar"
    title = {"ci": "品質測試", "crawl": ("01｜全台資料爬取與更新" if is_frt else "01｜資料爬取與更新"),
             "pages": "02｜網站部署"}[kind]
    add("本次執行編號", os.environ.get("GITHUB_RUN_NUMBER"))
    add("執行紀錄", "[開啟此次執行](https://github.com/" +
        os.environ.get("GITHUB_REPOSITORY", "fafagoback/" + repo_name) +
        "/actions/runs/" + os.environ.get("GITHUB_RUN_ID", "") + ")")
    if kind == "ci":
        path = Path("action-reports/python-tests.log")
        content = path.read_text(encoding="utf-8", errors="replace") if path.exists() else ""
        matches = re.findall(r"Ran (\d+) tests? in", content)
        add("單元測試數", integer(matches[-1]) if matches else "未取得")
        add("單元測試結果", "通過" if matches and re.search(r"(?m)^OK\b", content) else
            ("未通過" if matches else "未取得"))
        add("前端程式測試", "通過" if Path("action-reports/frontend.ok").exists() else "未確認通過")
        add("工作流程設定檢查", "通過" if Path("action-reports/workflows.ok").exists() else "未確認通過")
        add("品質測試結果", result(os.environ.get("CI_RESULT")))
        m = read("action-reports/live-manifest.json")
        if m:
            catalog(m, "目前網站")
        add("網站部署", "本流程沒有部署網站")
    elif kind == "crawl":
        add("店家清單掃描", result(os.environ.get("DISCOVER_RESULT")))
        shard = os.environ.get("SHARD_RESULT")
        ingest = os.environ.get("INGEST_RESULT")
        m = read("action-reports/metrics/shard-reconciliation.json")
        add("分工抓取", crawl_result(shard, ingest, m))
        add("工作機分工最終狀態", result(ingest) if os.environ.get("GITHUB_REPOSITORY") == "fafagoback/FoodRadar-TW" else result(shard))
        counts = crawl_job_counts() if os.environ.get("GH_TOKEN") else None
        if counts is not None:
            failed, recovered = counts
            add("失敗的實體工作機", integer(failed))
            add("替補成功的工作機鏈（含接手輪）", integer(recovered))
        add("Raw 彙整與發布", result(ingest))
        if m:
            total = m.get("captured_stores")
            good = m.get("verified_stores")
            add("本次發現店家數", integer(m.get("feed_union")))
            add("本次抓取店家數", integer(total))
            add("成功抓取店家數", integer(good))
            add("抓取失敗店家數", integer(m.get("failed_stores")))
            if m.get("complete") is True:
                add("本輪店家完整性", "全部驗證通過")
            elif m.get("partial_replayable") is True:
                add("本輪店家完整性", "部分店家未通過：隔離失敗店家，保留既有可信資料")
                messages.append("本輪只允許更新已完整驗證的店家；未通過的店家不採用本次商品或價格，不算作成功抓取。")
            else:
                add("本輪店家完整性", "未通過發布條件")
            for failure in (m.get("failed_store_details") or [])[:20]:
                if isinstance(failure, dict):
                    add("未驗證店家 " + str(failure.get("uuid", "")), failure.get("error"))
            add("店家抓取成功率", ratio(good, total))
            add("原始網路回應數", integer(m.get("raw_responses")))
            add("實際請求次數", integer(m.get("sum_api_requests")))
            if total:
                add("平均每店 API 請求次數", round(m.get("sum_api_requests",0)/total,2))
            add("HF Raw 上傳與驗證秒數", m.get("hf_archive_upload_verify_seconds"))
            add("店家探索耗時（秒）",m.get("discovery_seconds"))
            add("Artifact 下載耗時（秒）",m.get("artifact_download_seconds"))
            add("Raw 串流準備耗時（秒）",m.get("raw_stream_prepare_seconds"))
            if "final_worker_metrics_count" in m:
                add("具備最終累計統計的工作機",f"{m['final_worker_metrics_count']}/{m.get('runners',15)}")
                if m["final_worker_metrics_count"] != m.get("runners",15):
                    messages.append("部分工作機最終統計缺失；API、429、SB 及耗時累計可能為下限，不能視為完整總數。")
            if "worker_artifact_uploads" in m:
                add("爬蟲工作機成果上傳次數", integer(m["worker_artifact_uploads"]))
            for row in m.get("worker_timing", []):
                add("工作機 %02d" % row["worker"],
                    "處理 %s 家；成功 %s；失敗 %s；API %s；429 %s；SB RPC %s；上傳 %s；運作 %s 秒；領取 %s 秒；閒置 %s 秒；最後完成 %s 秒" %
                    (row["stores"], row.get("successes","—"), row.get("failed","—"), row["requests"],
                     row.get("api_429","—"), row.get("sb_queue",{}).get("rpc_calls","—"), row["uploads"],
                     row.get("worker_seconds","—"), row.get("claim_seconds","—"), row.get("idle_queue_seconds","—"),
                     row.get("last_task_finish_seconds","—")))
            add("流量限制異常次數", integer(m.get("sum_429_events")))
            add("漏抓店家數", integer(m.get("owner_discovery_gap")))
            add("爬蟲工作機數", integer(m.get("runners")))
            add("同時工作機上限", integer(m.get("max_parallel_runners", 15)))
            add("每台店家執行緒上限", integer(m.get("thread_limit_per_runner")))
            for row in m.get("worker_timing", []):
                add("工作機 %02d 壓縮／SB" % row["worker"],
                    "壓縮工作累計 %s 秒；Artifact 上傳 %s 秒；SB HTTP %s 秒；SB 重試等待 %s 秒" %
                    (row.get("compression_cpu_wall_sum_seconds","—"), row.get("artifact_upload_seconds","—"),row.get("sb_queue",{}).get("http_seconds","—"), row.get("sb_queue",{}).get("retry_seconds","—")))
        else:
            messages.append("本次沒有完整分工抓取統計；重新發布或前段失敗時，不以歷史數量冒充本次抓取成果。")
        m = read("action-reports/metrics/current.json")
        catalog(m, "產出資料")
        direct=read("action-reports/metrics/direct-db-report.json")
        if isinstance(direct,dict):
            for phase,seconds in (direct.get("phase_seconds") or {}).items():
                add("第16台｜"+phase,f"{seconds} 秒")
            for phase,value in (direct.get("static_timing") or {}).items():
                add("靜態資料｜"+phase, value)
        if direct:
            add("精簡資料庫總容量",mb(direct.get("compact_bytes")))
            add("單店暫存記憶體資料庫峰值",mb(direct.get("max_shop_scratch_bytes")))
            add("資料庫與網站完整處理秒數",direct.get("seconds"))
        ingested = os.environ.get("INGEST_RESULT") == "success"
        succeeded = ingested and isinstance(m, dict)
        raw_only = ingested and isinstance(read("action-reports/metrics/shard-reconciliation.json"), dict) and not succeeded
        add("資料更新結果", "已完成驗證並產出新的可部署資料包" if succeeded else
            "HF Raw 已驗證，等待 15 台 DB 工作機處理" if raw_only else
            "未完成可確認的資料更新")
        add("網站部署結果", "等待 DB16 驗證及網站 02 部署" if raw_only else
            "尚待網站部署" if succeeded else "本次無法宣稱網站部署成功")
        if os.environ.get("GITHUB_REPOSITORY") == "fafagoback/FoodRadar-TW":
            messages.append("個別工作機失敗僅記錄及自動替補；01 成功以 DB 正式發布與 02 成功觸發為準。")
        else:
            messages.append("原始工作機紅叉保留；最終流程以 Raw、DB 發布及網站驗收為準。")
    elif kind == "pages":
        deploy = os.environ.get("DEPLOY_RESULT")
        add("資料更新確認", "使用既有已驗證資料" if os.environ.get("GATE_RESULT") == "skipped"
            else result(os.environ.get("GATE_RESULT")))
        add("網站發布作業", result(deploy))
        m = read("action-reports/metrics/manifest.json")
        catalog(m, "網站")
        version = read("action-reports/metrics/version.json")
        if isinstance(version, dict):
            add("部署的資料批次", version.get("batch"))
            add("網站版本", version.get("version"))
        complete = deploy == "success"
        add("最終部署結論", "**網站已成功部署**" if complete else
            "**網站未成功部署**")
        add("網站網址", f"[開啟 {repo_name}](https://fafagoback.github.io/{repo_name}/)")
        messages.append("網站發布及線上版號核對成功，即判定部署成功。")
    lines = ["## " + project_name + " " + title, "", "| 指標 | 實際結果 |", "|---|---|"]
    lines.extend("| " + key + " | " + value + " |" for key, value in rows)
    if messages:
        lines.extend(["", "### 補充說明"])
        lines.extend("- " + message for message in messages)
    data = "\n".join(lines) + "\n"
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as stream:
            stream.write(data)
    print(data)


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("capture", "ci", "crawl", "pages"):
        raise SystemExit("請指定執行報告類型")
    main(sys.argv[1])
