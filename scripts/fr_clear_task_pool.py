"""Clear the project crawl and DB task pools for a genuinely new run."""
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from oidc_rpc import fetch_oidc_token

ENDPOINT = "https://unapiwajmgqqtdkixaab.supabase.co/functions/v1/fr-task-pool-clear"
AUDIENCE = "foodradar:task-pool-clear"

def request_json(url, headers, body=None):
    request = urllib.request.Request(url, data=body, headers=headers)
    for attempt in range(3):
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            if exc.code < 500 or attempt == 2:
                raise RuntimeError(f"Task pool reset HTTP {exc.code}") from None
        except (OSError, TimeoutError):
            if attempt == 2:
                raise RuntimeError("Task pool reset connection failed") from None
        time.sleep(2 ** attempt)

def main():
    if int(os.environ.get("GITHUB_RUN_ATTEMPT","1"))!=1:
        raise RuntimeError("Rerun must preserve the original task pools; use the resume path")
    token = fetch_oidc_token(AUDIENCE, timeout=30)
    result = request_json(ENDPOINT, {
        "X-FR-Workflow-Token": token,
        "Content-Type": "application/json",
    }, b"{}")
    if (str(result.get("run_id")) != os.environ["GITHUB_RUN_ID"]
            or int(result.get("run_attempt", 0)) != int(os.environ["GITHUB_RUN_ATTEMPT"])
            or type(result.get("deleted")) is not int or result["deleted"] < 0
            or type(result.get("deleted_db")) is not int or result["deleted_db"]<0):
        raise RuntimeError("Unexpected SB task-pool clear confirmation")
    message = f"已清除爬蟲 {result['deleted']} 筆、DB {result['deleted_db']} 筆 SB 任務；保留表結構"
    print(message)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as out:
            out.write(message + "\n")

if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("任務池清空失敗，禁止爬取：" + str(exc), file=sys.stderr)
        sys.exit(1)
