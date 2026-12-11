"""Gateway reliability policy — THIS is the file you edit (Parts B and C).

The frozen gateway (vlab/gateway.py) imports this module and calls the hooks
below on every request. The starter version runs, but it is naive on purpose:
no retry, no circuit breaker, no per-tenant limit, no load shedding. Measure
it first (`make baseline`, `make chaos`), then improve one hook at a time and
measure again. Keep every change you can justify with a number.

Rules: standard library only; do not import from vlab/; keep hook signatures.
"""
from __future__ import annotations

import random
import threading
import time

# --------------------------------------------------------------------------
# Tunables. The lab reads these; justify each value in REPORT.md.
# --------------------------------------------------------------------------
CONFIG = {
    "primary_model": "main-large",
    "fallback_model": "fallback-small",  # degrade to the small model when main fails / breaker open
    "max_attempts": 3,               # total tries per model (1 = no retry)
    "backoff_base_s": 0.05,          # full-jitter base: U(0, min(cap, base*2^attempt))
    "backoff_cap_s": 0.3,            # cap per wait, keeps one retry well inside the 800 ms TTFT SLO
    "request_timeout_s": 10.0,       # per provider call
    "max_inflight": 14,              # gateway concurrency cap (C)
    "shed_p95_ttft_ms": 650.0,       # latency guard: shed when recent p95 TTFT is this close to the SLO...
    "shed_min_inflight": 10,         # ...and the queue behind the 6 decode slots is already long
    "tenant_rate_per_s": 10.0,       # token-bucket refill per tenant, requests/s (C)
    "tenant_burst": 20,              # token-bucket capacity per tenant (C)
    "fair_inflight": 6,              # gateway counts as congested from this many in-flight requests...
    "fair_reserve": 0.5,             # ...then a tenant whose bucket is below 50% (over its share) is refused
    "breaker_failure_threshold": 5,  # consecutive failures that open the breaker (B)
    "breaker_reset_s": 2.0,          # how long the breaker stays open (B)
}


# --------------------------------------------------------------------------
# B1 · Retry with backoff
# --------------------------------------------------------------------------
def backoff_delay(attempt: int, retry_after_s: float | None, rng: random.Random) -> float:
    """Seconds to wait before retry number `attempt` (1 = first retry).

    `retry_after_s` is the provider's `retry-after` header when it sent a 429,
    else None. TODO: exponential backoff with full jitter, honour retry-after,
    and cap the delay so a retry never blows the TTFT SLO on its own.
    """
    ceiling = min(CONFIG["backoff_cap_s"], CONFIG["backoff_base_s"] * (2 ** attempt))
    delay = rng.uniform(0.0, ceiling)          # full jitter
    if retry_after_s is not None:              # never come back sooner than the server asked
        delay = max(delay, retry_after_s)      # (429 itself is not retried, see is_retryable)
    return delay


# Transient server-side failures: overloaded (503), gateway/upstream timeout (504),
# bad gateway / broken stream (502), generic 500. Any other 4xx is a property of the
# request itself (bad body, bad key, unknown model): retrying cannot change the answer.
RETRYABLE = frozenset({500, 502, 503, 504})


def is_retryable(status: int) -> bool:
    """Which provider statuses are worth retrying? TODO: decide and justify."""
    return status in RETRYABLE


# --------------------------------------------------------------------------
# B2 · Circuit breaker (one instance per model)
# --------------------------------------------------------------------------
class CircuitBreaker:
    """TODO: closed -> open after N consecutive failures -> half-open after
    `reset_s` (let one probe through) -> closed on success / open on failure.
    The starter never opens, so every request keeps hammering a dead model."""

    def __init__(self, failure_threshold: int, reset_s: float):
        self.failure_threshold = failure_threshold
        self.reset_s = reset_s
        self.state = "closed"
        self.failures = 0           # consecutive failures while closed
        self.opened_at = 0.0
        self.probe_in_flight = False
        self.lock = threading.Lock()

    def allow(self) -> bool:
        with self.lock:
            if self.state == "closed":
                return True
            if self.state == "open":
                if now() - self.opened_at < self.reset_s:
                    return False
                self.state = "half_open"    # cool-down over: let exactly one probe through
                self.probe_in_flight = False
            if self.probe_in_flight:        # half-open, probe already out: others go to fallback
                return False
            self.probe_in_flight = True
            return True

    def record(self, success: bool) -> None:
        with self.lock:
            if success:
                self.state, self.failures, self.probe_in_flight = "closed", 0, False
                return
            if self.state == "half_open":   # probe failed: back to open, restart cool-down
                self.state, self.opened_at, self.probe_in_flight = "open", now(), False
                return
            self.failures += 1
            if self.state == "closed" and self.failures >= self.failure_threshold:
                self.state, self.opened_at = "open", now()


# --------------------------------------------------------------------------
# C1 · Per-tenant token bucket
# --------------------------------------------------------------------------
class TokenBucket:
    """Requests-per-second limit for one tenant. The starter allows everything.
    TODO: refill `rate_per_s` tokens per second up to `burst`; take one per
    request; must be thread-safe (the gateway is multi-threaded)."""

    def __init__(self, rate_per_s: float, burst: int):
        self.rate_per_s = rate_per_s
        self.burst = burst
        self.lock = threading.Lock()
        self.tokens = float(burst)   # start full: a tenant's first burst is allowed
        self.ts = now()

    def allow(self) -> bool:
        with self.lock:              # refill + take must be one atomic step
            t = now()
            self.tokens = min(float(self.burst), self.tokens + (t - self.ts) * self.rate_per_s)
            self.ts = t
            if self.tokens < 1.0:
                return False
            # Fair share under contention: a bucket below `fair_reserve` of its burst
            # means this tenant has been sending faster than its rate. While the
            # gateway is congested, only tenants still inside their share get in, so
            # the headroom left before max_inflight goes to light tenants.
            if (_load["inflight"] >= CONFIG["fair_inflight"]
                    and self.tokens < self.burst * CONFIG["fair_reserve"]):
                return False
            self.tokens -= 1.0
            return True


# Last in-flight count the gateway reported to should_shed (a gateway signal,
# read by TokenBucket on the next request; slightly stale by design).
_load = {"inflight": 0}


# --------------------------------------------------------------------------
# C2 · Admission control / load shedding
# --------------------------------------------------------------------------
def should_shed(inflight: int, recent_p95_ttft_ms: float | None) -> bool:
    """Called before a request is admitted. Return True to answer 503 now
    (fast failure) instead of queueing a request that will miss the SLO anyway.
    `inflight` = requests currently inside the gateway; `recent_p95_ttft_ms` =
    p95 TTFT of the last ~50 completed requests (None until enough data).
    TODO: shed on CONFIG["max_inflight"] and/or on latency."""
    _load["inflight"] = inflight
    if inflight >= CONFIG["max_inflight"]:
        return True
    # Latency guard: recent requests already near the SLO and there is a queue
    # behind the decode slots. Only applies above `shed_min_inflight`, so the
    # gateway always keeps admitting some work and the p95 signal keeps updating
    # (shedding everything on latency alone would freeze recent_p95 forever).
    return (recent_p95_ttft_ms is not None
            and recent_p95_ttft_ms > CONFIG["shed_p95_ttft_ms"]
            and inflight >= CONFIG["shed_min_inflight"])


def now() -> float:
    return time.monotonic()
