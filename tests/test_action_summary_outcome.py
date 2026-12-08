import importlib.util
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location("action_summary", Path(__file__).resolve().parents[1] / "scripts/action_summary.py")
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)


class ActionSummaryOutcomeTest(unittest.TestCase):
    def test_replaced_failure_is_not_business_failure(self):
        metrics = {"verified_stores": 366, "captured_stores": 370, "partial_replayable": True}
        self.assertIn("抓取及 Raw 驗證成功", report.crawl_result("failure", "success", metrics))

    def test_failed_ingest_or_low_rate_is_not_success(self):
        metrics = {"verified_stores": 94, "captured_stores": 100, "partial_replayable": True}
        self.assertNotIn("抓取及 Raw 驗證成功", report.crawl_result("failure", "success", metrics))
        self.assertNotIn("抓取及 Raw 驗證成功", report.crawl_result("success", "failure", metrics))

    def test_replacement_count_excludes_skips_and_non_crawl(self):
        def job(slot, generation, conclusion, step=None):
            return {"name": f"爬蟲工作機 {slot:02d} / 第 {generation} 台", "conclusion": conclusion,
                    "steps": [{"name": "動態工作機（失敗即紅叉）", "conclusion": step}]}
        self.assertEqual(report.replacement_counts([
            job(1, 1, "failure", "failure"), job(1, 2, "success", "success"),
            job(1, 3, "skipped"), job(5, 1, "failure"), job(5, 2, "success", "skipped"),
            {"name": "DB 工作機 1 / 第 1 台", "conclusion": "failure"},
            {**job(1, 1, "failure", "failure"), "name": "接手 爬蟲工作機 01 / 第 1 台"},
            {**job(1, 2, "success", "success"), "name": "接手 爬蟲工作機 01 / 第 2 台"}
        ]), (3, 2))


if __name__ == "__main__":
    unittest.main()
