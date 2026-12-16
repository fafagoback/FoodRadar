import sys,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from runner_pool.telemetry import Telemetry,worker_sample,format_report

class TelemetryTests(unittest.TestCase):
    def test_replacement_stale_and_duplicate(self):
        t=Telemetry()
        s=worker_sample({"requests":20,"rate_limit_events":2,"access_403_events":1,"cooldown_remaining_seconds":15,"cooldown_elapsed_seconds":10,"interval_seconds":0.65})
        t.observe(3,s,now=100)
        t.observe(3,s,now=110)  # same heartbeat must not refresh the sample
        h=[{"slot":3,"generation":1,"physical":3},{"slot":3,"generation":2,"physical":18}]
        rows=t.snapshot(h,{3:18},set(),now=120)
        self.assertEqual(rows[0]["state"],"已離線／已替補")
        self.assertEqual(rows[0]["age_seconds"],20)
        self.assertEqual(rows[1]["state"],"未知")
        t.observe(18,worker_sample({"requests":1,"rate_limit_events":1,"cooldown_remaining_seconds":10}),now=120)
        rows=t.snapshot(h,{3:18},set(),now=123)
        self.assertEqual(rows[1]["state"],"冷卻中")
        self.assertIn("累計 3 次",format_report(rows,15))
        self.assertEqual(t.snapshot(h,{3:18},set(),now=160)[1]["state"],"未知（心跳過期）")
        self.assertEqual(t.snapshot(h,{3:18},{3},now=160)[1]["state"],"已結束")

    def test_normal_workers_are_aggregated(self):
        t=Telemetry()
        history=[{"slot":1,"generation":1,"physical":1},{"slot":2,"generation":1,"physical":2}]
        t.observe(1,worker_sample({"requests":100}),now=100)
        t.observe(2,worker_sample({"requests":200,"rate_limit_events":1}),now=100)
        msg=format_report(t.snapshot(history,{1:1,2:2},set(),now=101),2)
        self.assertIn("API 請求 300 次",msg)
        self.assertNotIn("工作機 01（第1台）",msg)
        self.assertIn("工作機 02（第1台）",msg)

    def test_bad_metrics_ignored(self):
        t=Telemetry()
        t.observe(1,{"requests":-1})
        self.assertEqual(t.samples,{})

if __name__=="__main__":unittest.main()
