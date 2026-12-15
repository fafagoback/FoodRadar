import sys,threading,unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from menu_core import AdaptiveRateLimiter
from crawl_rate_policy import install

CFG={"initial_req_s":11,"fallback_req_s":8,"cooldown_seconds":75}

class TieredRateTests(unittest.TestCase):
    def setup_policy(self,config=None,**kwargs):
        l=AdaptiveRateLimiter()
        p=install(l,config or CFG,**kwargs)
        return l,p
    def test_rate_stages_cooldown_and_no_recovery(self):
        l,p=self.setup_policy()
        self.assertAlmostEqual(l.current_interval,1/11)
        with patch("crawl_rate_policy.time.monotonic",return_value=100):
            p.local.epoch=0
            l.trigger_backoff(15)
            self.assertEqual(p.stage,1)
            self.assertEqual(l.current_interval,1/8)
            self.assertEqual(l.pause_until,175)
        with patch("crawl_rate_policy.time.monotonic",return_value=101):
            p.local.epoch=0
            l.trigger_backoff(15,retry_after=120)
            self.assertEqual(p.stage,1)
            self.assertEqual(l.pause_until,221)
        with patch("crawl_rate_policy.time.monotonic",return_value=222):
            p.local.epoch=1
            l.trigger_backoff(15)
            self.assertEqual(p.stage,2)
            self.assertEqual((l.min_interval,l.max_interval),(.18,.30))
            self.assertEqual(l.pause_until,297)
        for _ in range(1000):l.record_success()
        self.assertEqual(l.current_interval,.18)
    def test_eight_concurrent_old_responses_one_stage(self):
        l,p=self.setup_policy()
        barrier=threading.Barrier(8)
        def worker():
            p.local.epoch=0
            barrier.wait()
            l.trigger_backoff(15)
        threads=[threading.Thread(target=worker) for _ in range(8)]
        for t in threads:t.start()
        for t in threads:t.join()
        self.assertEqual(p.stage,1)
        self.assertEqual(l.throttle_events,8)
    def test_replacement_inherits_and_does_not_reset(self):
        l,p=self.setup_policy(inherited={"stage":1,"remaining_seconds":150},replacement=True)
        self.assertEqual(l.current_interval,.125)
        self.assertGreater(l.cooldown_remaining(),149)
        l,p=self.setup_policy(replacement=True)
        self.assertEqual(p.stage,2)
        self.assertEqual(l.cooldown_remaining(),0)
        l,p=self.setup_policy(inherited={"stage":2,"blocked":True},replacement=True)
        self.assertTrue(l.access_stopped())
        with self.assertRaises(RuntimeError):l.wait()
    def test_equal_initial_rate_skips_duplicate_stage(self):
        l,p=self.setup_policy(config={**CFG,"initial_req_s":8})
        self.assertEqual(p.stage,1)
        self.assertEqual(l.current_interval,.125)
        l.trigger_backoff(15)
        self.assertEqual(p.stage,2)
        self.assertEqual(l.current_interval,.18)
    def test_replacement_only_waits_remaining_cooldown(self):
        l,p=self.setup_policy(inherited={"stage":1,"remaining_seconds":5},replacement=True)
        self.assertGreater(l.cooldown_remaining(),4)
        self.assertLessEqual(l.cooldown_remaining(),5)
    def test_persistent_final_stage_stops(self):
        l,p=self.setup_policy(inherited={"stage":2})
        for epoch in range(3):
            p.local.epoch=epoch
            l.trigger_backoff(15)
        self.assertTrue(l.access_stopped())
        self.assertEqual(p.stage,2)
    def test_retry_after_response_hook(self):
        l,p=self.setup_policy()
        class Response:headers={"Retry-After":"180"}
        with patch("crawl_rate_policy.time.monotonic",return_value=100):
            p.remember_response(Response())
            l.trigger_backoff(15)
            self.assertEqual(l.pause_until,280)
    def test_recycle_preserves_cooldown_and_stops_admission(self):
        states=[]
        cfg={**CFG,"restart_on_rate_drop":True,"start_at_legacy":True}
        l,p=self.setup_policy(config=cfg,publish=states.append)
        self.assertEqual(p.stage,2)
        l.wait()
        l.trigger_backoff(15,retry_after=180)
        self.assertTrue(p.should_recycle())
        self.assertTrue(l.access_stopped())
        self.assertFalse(p.state()["blocked"])
        self.assertGreater(states[-1]["remaining_seconds"],179)
        with self.assertRaises(RuntimeError):l.wait()
        successor,q=self.setup_policy(config=cfg,publish=states.append,inherited=p.state(),replacement=True)
        self.assertFalse(q.should_recycle())
        self.assertFalse(successor.access_stopped())
        self.assertGreater(successor.cooldown_remaining(),179)
        self.assertEqual(successor.current_interval,.65)
        self.assertEqual(q.legacy_throttles,1)

    def test_hard_stop_never_requests_recycle(self):
        cfg={**CFG,"restart_on_rate_drop":True,"start_at_legacy":True}
        l,p=self.setup_policy(config=cfg,publish=lambda state:None,
                              inherited={"stage":2,"legacy_throttles":2,"interval_seconds":1.04})
        l.trigger_backoff(15)
        self.assertTrue(p.state()["blocked"])
        self.assertFalse(p.should_recycle())

    def test_other_limiter_unchanged(self):
        l,p=self.setup_policy()
        original=AdaptiveRateLimiter()
        self.assertEqual(original.min_interval,.18)
        self.assertEqual(original.max_interval,.30)

    def test_registry_isolates_and_inherits_logical_slot_state(self):
        from runner_pool.replacement import Registry,physical_id
        from runner_pool.storage import Pool
        import tempfile,uuid
        with tempfile.TemporaryDirectory() as tmp:
            pool=Pool(Path(tmp)/"pool.sqlite","123",1,"crawl")
            try:
                pool.dispatch(0,"seed","seed",{"rows":[{"sid":"a"}],"epoch":"e","source_sha":"s"})
                r=Registry(pool)
                def call(peer,op,args):
                    return r.dispatch(peer,uuid.uuid4().hex,op,args)
                def admit(slot,gen):
                    peer=physical_id(slot,gen)
                    proofs=[call(peer,"slot_probe",{"nonce":uuid.uuid4().hex})["proof"] for _ in range(3)]
                    call(peer,"slot_confirm",{"proofs":proofs,"rtt_ms":1})
                    return peer
                one=admit(1,1)
                two=admit(2,1)
                self.assertEqual(call(one,"crawl_rate_state",{}),{})
                sample={"stage":1,"interval_seconds":.125,"remaining_seconds":120,
                        "legacy_throttles":0,"blocked":False}
                call(one,"crawl_rate_state",{"state":sample})
                self.assertEqual(call(two,"crawl_rate_state",{}),{})
                r.retire(1,1,"hardware failure")
                replacement=admit(1,2)
                inherited=call(replacement,"crawl_rate_state",{})
                self.assertEqual(inherited["stage"],1)
                self.assertGreater(inherited["remaining_seconds"],119)
                with self.assertRaises(ValueError):
                    call(one,"crawl_rate_state",{"state":sample})
                call(replacement,"crawl_rate_state",{"state":{**sample,"stage":2,"interval_seconds":.18,"blocked":True}})
                r.retire(1,2,"completed with access stop")
                third=admit(1,3)
                self.assertTrue(call(third,"crawl_rate_state",{})["blocked"])
                self.assertEqual(call(two,"crawl_rate_state",{}),{})
                fresh=Registry(pool)
                self.assertTrue(fresh.rate_states[1]["blocked"])
                self.assertGreater(fresh.rate_states[1]["until"]-__import__("time").monotonic(),119)
                self.assertNotIn(2,fresh.rate_states)
            finally:
                pool.db.close()

    def test_queued_waiter_obeys_new_stage_and_cooldown(self):
        import time
        l,p=self.setup_policy()
        l.wait()
        started=threading.Event()
        done=threading.Event()
        def waiter():
            started.set()
            l.wait()
            done.set()
        t=threading.Thread(target=waiter,daemon=True)
        t.start()
        self.assertTrue(started.wait(1))
        l.trigger_backoff(15)
        self.assertFalse(done.wait(.15))
        with l.condition:
            l.pause_until=time.monotonic()+.06
            l.condition.notify_all()
        self.assertFalse(done.wait(.025))
        self.assertTrue(done.wait(1))
        t.join(1)
        self.assertEqual(p.stage,1)

    def test_fixed_floor_rate_transitions_and_replacement(self):
        cfg={"initial_req_s":8,"fallback_req_s":6,"floor_req_s":4.17,
             "cooldown_seconds":0,"restart_on_rate_drop":True}
        states=[]
        l,p=self.setup_policy(config=cfg,publish=states.append)
        self.assertAlmostEqual(l.current_interval,1/8)
        l.trigger_backoff(15)
        self.assertEqual(p.stage,1)
        self.assertAlmostEqual(l.current_interval,1/6)
        self.assertEqual(l.cooldown_remaining(),0)
        self.assertTrue(p.should_recycle())
        l,p=self.setup_policy(config=cfg,publish=states.append,inherited=p.state(),replacement=True)
        self.assertAlmostEqual(l.current_interval,1/6)
        l.trigger_backoff(15)
        self.assertEqual(p.stage,2)
        self.assertAlmostEqual(l.current_interval,1/4.17)
        self.assertEqual(l.cooldown_remaining(),0)
        for _ in range(4):
            l,p=self.setup_policy(config=cfg,publish=states.append,inherited=p.state(),replacement=True)
            l.trigger_backoff(15)
            self.assertAlmostEqual(l.current_interval,1/4.17)
            self.assertTrue(p.should_recycle())
            self.assertFalse(p.state()["blocked"])
        self.assertEqual(l.snapshot()["target_req_s"],4.17)

    def test_fixed_floor_respects_server_retry_after(self):
        cfg={"initial_req_s":8,"fallback_req_s":6,"floor_req_s":4.17,
             "cooldown_seconds":0,"restart_on_rate_drop":True}
        l,p=self.setup_policy(config=cfg,publish=lambda state:None)
        l.trigger_backoff(15,retry_after=90)
        self.assertGreater(l.cooldown_remaining(),89)
        l,p=self.setup_policy(config=cfg,publish=lambda state:None,inherited=p.state(),replacement=True)
        self.assertGreater(l.cooldown_remaining(),89)
        self.assertAlmostEqual(l.current_interval,1/6)

if __name__=="__main__":unittest.main()
