"""Stateful transaction stream generator calibrating fraud, noise, and jitter rates."""

from __future__ import annotations

import random
from collections import Counter, deque
from datetime import datetime

from .config import ProducerConfig
from .patterns import (
    EventPair,
    build_abnormal_amount_fraud,
    build_borderline_noise,
    build_burst_fraud,
    build_failed_payment_fraud,
    build_normal_event,
    utc_now,
)
from .pools import ReferencePools, UserProfile

_AVG_FRAUD_LEN = (6.0 + 4.0 + 1.0) / 3.0
_AVG_NOISE_LEN = (4.0 + 2.0) / 2.0


def compute_decision_probabilities(fraud_rate: float, noise_rate: float) -> tuple[float, float]:
    """Convert target event-level rates into sequence-trigger probabilities."""
    normal_rate = max(0.0, 1.0 - fraud_rate - noise_rate)
    w_fraud = fraud_rate / _AVG_FRAUD_LEN
    w_noise = noise_rate / _AVG_NOISE_LEN
    total = w_fraud + w_noise + normal_rate
    if total <= 0.0:
        return 0.0, 0.0
    return w_fraud / total, w_noise / total


class TransactionStreamGenerator:
    """Produces a calibrated stream of (event, ground_truth) pairs."""

    def __init__(self, config: ProducerConfig, pools: ReferencePools) -> None:
        self.config = config
        self.pools = pools
        self.rng = random.Random(config.seed)
        self._pending: deque[EventPair] = deque()
        self._warm_users: list[UserProfile] = []
        self._p_fraud, self._p_noise = compute_decision_probabilities(
            config.fraud_rate, config.noise_rate
        )
        self.emitted_total = 0
        self.emitted_fraud = 0
        self.reason_counts: Counter[str] = Counter()

    def next_event(self, now: datetime | None = None) -> EventPair:
        """Return the next (kafka_event, ground_truth_record) pair."""
        if not self._pending:
            ts = now or utc_now()
            roll = self.rng.random()
            if roll < self._p_fraud:
                self._enqueue_fraud(ts)
            elif roll < self._p_fraud + self._p_noise:
                self._pending.extend(build_borderline_noise(self.rng, self.pools, ts))
            else:
                pair, user = build_normal_event(
                    self.rng, self.pools, ts, jitter_rate=self.config.jitter_rate
                )
                if user.normal_txn_count == 3:
                    self._warm_users.append(user)
                self._pending.append(pair)

        event, truth = self._pending.popleft()
        self.emitted_total += 1
        if truth["is_fraud"]:
            self.emitted_fraud += 1
            if truth["injected_reason"]:
                self.reason_counts[truth["injected_reason"]] += 1
        return event, truth

    def _enqueue_fraud(self, now: datetime) -> None:
        pattern_roll = self.rng.random()
        if pattern_roll < 1.0 / 3.0:
            self._pending.extend(build_burst_fraud(self.rng, self.pools, now))
        elif pattern_roll < 2.0 / 3.0:
            self._pending.extend(build_failed_payment_fraud(self.rng, self.pools, now))
        elif self._warm_users:
            user = self.rng.choice(self._warm_users)
            self._pending.append(build_abnormal_amount_fraud(self.rng, self.pools, user, now))
        else:
            # Cold-start fallback until at least one user reaches 3 normal transactions
            self._pending.extend(build_burst_fraud(self.rng, self.pools, now))
