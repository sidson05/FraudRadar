"""Unit tests for the Phase 2 high-throughput transaction producer."""

from __future__ import annotations

import json
import random
import time
from datetime import UTC, datetime, timedelta

import pytest

from producer.config import ProducerConfig, parse_args
from producer.generator import TransactionStreamGenerator
from producer.patterns import (
    ABNORMAL_AMOUNT_REASON,
    BURST_REASON,
    FAILED_PAYMENTS_REASON,
    build_abnormal_amount_fraud,
    build_burst_fraud,
    build_failed_payment_fraud,
    build_normal_event,
)
from producer.pools import build_reference_pools
from producer.producer import run_producer
from producer.rate_limiter import RateLimiter

REQUIRED_EVENT_KEYS = {
    "txn_id",
    "user_id",
    "amount",
    "payment_status",
    "merchant",
    "city",
    "event_time",
    "produced_at",
}


def _parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def test_event_schema_and_no_ground_truth_leakage() -> None:
    pools = build_reference_pools(num_users=50, num_merchants=10, num_cities=5, seed=7)
    config = ProducerConfig(num_users=50, num_merchants=10, num_cities=5, seed=7)
    gen = TransactionStreamGenerator(config=config, pools=pools)

    event, truth = gen.next_event()
    assert set(event.keys()) == REQUIRED_EVENT_KEYS
    assert "is_fraud" not in event
    assert "injected_reason" not in event
    assert truth["txn_id"] == event["txn_id"]
    assert isinstance(truth["is_fraud"], bool)


def test_burst_and_failed_payment_fraud_patterns() -> None:
    pools = build_reference_pools(num_users=20, num_merchants=5, num_cities=5, seed=11)
    rng = random.Random(11)
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)

    burst_pairs = build_burst_fraud(rng, pools, now)
    assert len(burst_pairs) >= 5
    burst_users = {ev["user_id"] for ev, _ in burst_pairs}
    assert len(burst_users) == 1
    times = [_parse_iso(ev["event_time"]) for ev, _ in burst_pairs]
    assert (max(times) - min(times)) <= timedelta(minutes=2)
    assert all(tr["is_fraud"] and tr["injected_reason"] == BURST_REASON for _, tr in burst_pairs)

    failed_pairs = build_failed_payment_fraud(rng, pools, now)
    assert len(failed_pairs) >= 3
    assert all(ev["payment_status"] == "FAILED" for ev, _ in failed_pairs)
    assert all(
        tr["is_fraud"] and tr["injected_reason"] == FAILED_PAYMENTS_REASON
        for _, tr in failed_pairs
    )


def test_abnormal_amount_fraud_exceeds_10x_baseline() -> None:
    pools = build_reference_pools(num_users=20, num_merchants=5, num_cities=5, seed=19)
    rng = random.Random(19)
    user = pools.users[0]
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)

    event, truth = build_abnormal_amount_fraud(rng, pools, user, now)
    assert event["user_id"] == user.user_id
    assert event["amount"] > 10.0 * user.baseline_avg
    assert truth["is_fraud"] is True
    assert truth["injected_reason"] == ABNORMAL_AMOUNT_REASON


def test_out_of_order_jitter_generated() -> None:
    pools = build_reference_pools(num_users=20, num_merchants=5, num_cities=5, seed=23)
    rng = random.Random(23)
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)

    delays = []
    for _ in range(200):
        (event, _), _ = build_normal_event(rng, pools, now, jitter_rate=0.5)
        delay_sec = (
            _parse_iso(event["produced_at"]) - _parse_iso(event["event_time"])
        ).total_seconds()
        delays.append(delay_sec)

    delayed = [d for d in delays if d >= 30.0]
    assert len(delayed) > 50
    assert max(delayed) <= 180.0


def test_calibrated_fraud_rate_within_2_to_3_percent() -> None:
    pools = build_reference_pools(num_users=200, num_merchants=20, num_cities=10, seed=42)
    config = ProducerConfig(
        num_users=200,
        num_merchants=20,
        num_cities=10,
        fraud_rate=0.025,
        noise_rate=0.005,
        seed=42,
    )
    gen = TransactionStreamGenerator(config=config, pools=pools)

    for _ in range(20000):
        gen.next_event()

    actual_fraud_rate = gen.emitted_fraud / gen.emitted_total
    assert 0.018 <= actual_fraud_rate <= 0.032
    assert set(gen.reason_counts.keys()) == {
        BURST_REASON,
        FAILED_PAYMENTS_REASON,
        ABNORMAL_AMOUNT_REASON,
    }


def test_dry_run_producer_writes_ground_truth_and_mirror(tmp_path) -> None:
    gt_file = tmp_path / "gt.jsonl"
    ev_file = tmp_path / "events.jsonl"
    config = parse_args(
        [
            "--dry-run",
            "--rate",
            "0",
            "--total-events",
            "1000",
            "--num-users",
            "100",
            "--ground-truth-path",
            str(gt_file),
            "--events-out-path",
            str(ev_file),
        ]
    )
    summary = run_producer(config)

    assert summary["total_events"] == 1000
    gt_lines = gt_file.read_text(encoding="utf-8").strip().splitlines()
    ev_lines = ev_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(gt_lines) == 1000
    assert len(ev_lines) == 1000

    first_ev = json.loads(ev_lines[0])
    first_gt = json.loads(gt_lines[0])
    assert "is_fraud" not in first_ev
    assert first_ev["txn_id"] == first_gt["txn_id"]


def test_rate_limiter_paces_output() -> None:
    limiter = RateLimiter(target_rate=2000, burst_window_sec=0.01)
    start = time.perf_counter()
    for _ in range(10):
        limiter.acquire(50)  # 500 events total -> ~0.25s minus initial 20-token burst
    elapsed = time.perf_counter() - start
    assert elapsed >= 0.18


def test_invalid_config_raises() -> None:
    with pytest.raises(ValueError):
        ProducerConfig(fraud_rate=1.5).validate()
