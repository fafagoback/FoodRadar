"""Optional per-worker tiered rate policy, using the existing shared limiter.

Install once at worker startup. Keep the singleton identity because capture and
catalog modules have already imported it. This adapter touches only live pacing;
no raw capture, product decoding or historical checkpoint contract changes.
"""
import json
import math
import random
import threading
import time
from menu_core import response_retry_after


class TieredRatePolicy:
    def __init__(self, limiter, config, inherited=None, replacement=False, publish=None):
        self.limiter = limiter
        self.rates = (float(config["initial_req_s"]), float(config["fallback_req_s"]))
        self.fixed_floor = "floor_req_s" in config
        if self.fixed_floor:
            self.rates += (float(config["floor_req_s"]),)
        self.minimum_cooldown = float(config["cooldown_seconds"])
        valid_rates = (self.rates[0] >= self.rates[1] >= self.rates[2] > 0
                       if self.fixed_floor else self.rates[0] >= self.rates[1] > 1 / limiter.min_interval)
        if not (all(math.isfinite(x) for x in (*self.rates, self.minimum_cooldown))
                and valid_rates
                and self.minimum_cooldown >= (0 if self.fixed_floor else 75)):
            raise ValueError("Invalid tiered crawl rate configuration")
        self.legacy = (limiter.min_interval, limiter.max_interval)
        self.local = threading.local()
        self.original_snapshot = limiter.snapshot
        self.hard_stopped = limiter.access_stopped
        self.recycle = threading.Event()
        self.recycle_enabled = config.get("restart_on_rate_drop") is True and publish is not None
        self.start_at_legacy = config.get("start_at_legacy") is True
        self.publish = publish
        self.epoch = 0
        self.stage = 0
        self.legacy_throttles = 0
        inherited = inherited or {}
        with limiter.condition:
            # Unknown previous physical-worker state is never reset to 11.
            self.stage = int(inherited.get("stage", 2 if replacement or self.start_at_legacy else (1 if self.rates[0] == self.rates[1] else 0)))
            if self.start_at_legacy:
                self.stage = 2
            if self.stage not in (0, 1, 2):
                raise ValueError("Invalid inherited rate stage")
            if replacement and self.stage == 0 and not self.fixed_floor:
                self.stage = 2
            elif self.stage == 0 and self.rates[0] == self.rates[1]:
                self.stage = 1
            self._apply_stage()
            self.legacy_throttles = int(inherited.get("legacy_throttles", 0))
            if self.stage == 2 and not self.fixed_floor:
                limiter.current_interval = max(limiter.current_interval, float(inherited.get("interval_seconds", 0)))
            wait = max(0., float(inherited.get("remaining_seconds", 0)))
            if wait:
                limiter.pause_until = max(limiter.pause_until, time.monotonic() + wait)
                limiter.cooldown_scheduled_seconds += wait
            if inherited.get("blocked"):
                limiter._access_stopped.set()
        limiter.access_stopped = lambda: self.hard_stopped() or self.recycle.is_set()
        limiter.wait = self.wait
        limiter.record_success = self.record_success
        limiter.trigger_backoff = self.trigger_backoff
        limiter.snapshot = self.snapshot
        limiter._tiered_rate_policy = self
        print("API_RATE_POLICY_START=" + json.dumps(self.state()), flush=True)

    def _apply_stage(self):
        l = self.limiter
        if self.stage < 2 or self.fixed_floor:
            l.min_interval = l.max_interval = 1 / self.rates[self.stage]
        else:
            l.min_interval, l.max_interval = self.legacy
        l.current_interval = l.min_interval

    def remember_response(self, response, *args, **kwargs):
        # Includes metadata refresh's application-level 429 path, which
        # historically did not explicitly pass the Retry-After header.
        self.local.retry_after = response_retry_after(response)
        return response

    def wait(self):
        l = self.limiter
        started = time.monotonic()
        ticket = object()
        jitter_fraction = random.random()
        with l.condition:
            l.pending.append(ticket)
            l.peak_waiters = max(l.peak_waiters, len(l.pending))
            try:
                while True:
                    if l.access_stopped():
                        raise RuntimeError("worker access stopped")
                    if l.pending[0] is not ticket:
                        l.condition.wait()
                        continue
                    now = time.monotonic()
                    jitter = jitter_fraction * (l.max_interval - l.min_interval)
                    earliest = max(l.pause_until, l.last_request_time + l.current_interval + jitter)
                    if earliest <= now:
                        l.last_request_time = now
                        l.total_requests += 1
                        elapsed = now - started
                        l.wait_seconds += elapsed
                        l.max_wait_seconds = max(l.max_wait_seconds, elapsed)
                        self.local.epoch = self.epoch
                        self.local.retry_after = None
                        l.pending.popleft()
                        l.condition.notify_all()
                        return
                    l.condition.wait(timeout=earliest-now)
            finally:
                if ticket in l.pending:
                    l.pending.remove(ticket)
                    l.condition.notify_all()

    def record_success(self):
        l = self.limiter
        with l.condition:
            l.successful_requests += 1
            if getattr(self.local, "epoch", self.epoch) == self.epoch:
                l.success_streak += 1
                if l.success_streak >= 40:
                    self.legacy_throttles = 0
            # Never restore a higher rate within this run.

    def _state_locked(self):
        l = self.limiter
        return {"stage": self.stage, "interval_seconds": l.current_interval,
                "remaining_seconds": max(0., l.pause_until-time.monotonic()),
                "legacy_throttles": self.legacy_throttles,
                "blocked": self.hard_stopped()}

    def state(self):
        with self.limiter.condition:
            return self._state_locked()

    def trigger_backoff(self, backoff_seconds, reason="HTTP 429", retry_after=None):
        l = self.limiter
        with l.condition:
            now = time.monotonic()
            l.throttle_events += 1
            l.last_throttle_at = now
            l.success_streak = 0
            admitted_epoch = getattr(self.local, "epoch", self.epoch)
            distinct = admitted_epoch == self.epoch
            at_floor = self.stage == 2
            if distinct:
                self.epoch += 1
                if self.stage < 2:
                    self.stage += 1
                    self._apply_stage()
                else:
                    self.legacy_throttles += 1
                    if not self.fixed_floor:
                        l.current_interval = min(2., max(.65, round(l.current_interval*1.6,3)))
            server_wait = max(float(retry_after or 0), float(getattr(self.local, "retry_after", None) or 0))
            if self.fixed_floor:
                # No fixed cooldown for a rate transition. Honor upstream Retry-After;
                # at the floor retain bounded retry backoff instead of lowering throughput.
                floor_wait = max(float(backoff_seconds), min(480., 120. * 2**(min(self.legacy_throttles, 3)-1))) if at_floor and self.legacy_throttles else 0.
                seconds = max(self.minimum_cooldown, server_wait, floor_wait)
            else:
                seconds = max(self.minimum_cooldown, min(120., max(0., float(backoff_seconds))),
                              min(480., 120. * 2**(min(self.legacy_throttles, 3)-1)) if self.legacy_throttles else 0., server_wait)
            new_until = max(l.pause_until, now + seconds)
            l.cooldown_scheduled_seconds += max(0., new_until - max(now, l.pause_until))
            l.pause_until = new_until
            if self.legacy_throttles >= 3 and not self.fixed_floor:
                l._access_stopped.set()
            elif distinct and self.recycle_enabled and not self.hard_stopped():
                self.recycle.set()
            state = self._state_locked()
            l.condition.notify_all()
            print("API_RATE_LIMIT=" + json.dumps({
                "reason": reason, "cooldown_seconds": seconds,
                "interval_seconds": l.current_interval, "throttle_events": l.throttle_events,
                "distinct_episode": distinct, "rate_stage": self.stage+1,
                "blocked": state["blocked"], "restart_requested": self.should_recycle()}), flush=True)
        # Never hold the admission lock while performing a coordinator RPC.
        if self.publish is not None:
            try:
                self.publish(state)
            except Exception as exc:
                print("API_RATE_STATE_PUBLISH_FAILED=" + type(exc).__name__, flush=True)

    def should_recycle(self):
        return self.recycle.is_set() and not self.hard_stopped()

    def snapshot(self):
        result = self.original_snapshot()
        with self.limiter.condition:
            result.update(rate_stage=self.stage+1, rate_policy="tiered",
                          target_req_s=self.rates[self.stage] if self.stage<2 or self.fixed_floor else
                          round(1/(self.limiter.current_interval+(self.limiter.max_interval-self.limiter.min_interval)/2),3),
                          legacy_throttles=self.legacy_throttles,
                          restart_requested=self.should_recycle(),
                          hard_access_stopped=self.hard_stopped())
        return result


def install(limiter, config, inherited=None, replacement=False, publish=None):
    if hasattr(limiter, "_tiered_rate_policy"):
        raise RuntimeError("Tiered rate policy installed twice")
    return TieredRatePolicy(limiter, config, inherited, replacement, publish)
