"""Batch-paced token-bucket rate limiter for 1K-10K+ events/sec throughput control."""

from __future__ import annotations

import time


class RateLimiter:
    """Smoothly paces event emission at target_rate events/sec without micro-sleeping per event."""

    def __init__(self, target_rate: int, burst_window_sec: float = 0.05) -> None:
        self.target_rate = target_rate
        if target_rate <= 0:
            self._enabled = False
            self._capacity = 0.0
            self._tokens = 0.0
            self._last_refill = 0.0
            return

        self._enabled = True
        self._capacity = max(1.0, target_rate * burst_window_sec)
        self._tokens = self._capacity
        self._last_refill = time.perf_counter()

    def acquire(self, count: int = 1) -> None:
        if not self._enabled or count <= 0:
            return

        now = time.perf_counter()
        elapsed = now - self._last_refill
        self._last_refill = now
        self._tokens = min(self._capacity, self._tokens + elapsed * self.target_rate)
        self._tokens -= count

        if self._tokens < 0:
            sleep_for = -self._tokens / self.target_rate
            time.sleep(sleep_for)
            self._last_refill = time.perf_counter()
            self._tokens = 0.0
