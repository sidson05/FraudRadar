"""End-to-end deterministic test wiring Phase 2 producer into Phase 3 rule evaluation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pandas as pd

from producer.config import ProducerConfig
from producer.generator import TransactionStreamGenerator
from producer.patterns import (
    ABNORMAL_AMOUNT_REASON,
    BURST_REASON,
    FAILED_PAYMENTS_REASON,
)
from producer.pools import build_reference_pools
from spark_jobs.config import RuleConfig
from spark_jobs.rules import UserFraudState
from spark_jobs.stateful_processor import evaluate_user_dataframe


def test_producer_stream_detected_by_spark_rule_engine() -> None:
    """Verify all 3 producer fraud patterns are caught by evaluate_user_dataframe."""
    pools = build_reference_pools(num_users=1000, num_merchants=20, num_cities=10, seed=99)
    cfg = ProducerConfig(
        num_users=1000,
        num_merchants=20,
        num_cities=10,
        fraud_rate=0.04,
        noise_rate=0.005,
        jitter_rate=0.05,
        seed=99,
    )
    generator = TransactionStreamGenerator(config=cfg, pools=pools)

    # Simulate 2,400s (40 min) of traffic across 1,000 users (~0.4 txns/user per 2-min window)
    # so users build >=3 history for abnormal-amount checks without random 2-min burst collisions
    base_ts = datetime(2026, 12, 13, 12, 0, 0, tzinfo=timezone.utc)
    events = []
    truth_by_id = {}
    for i in range(8000):
        sim_now = base_ts + timedelta(milliseconds=i * 300)
        ev, tr = generator.next_event(now=sim_now)
        events.append(ev)
        truth_by_id[ev["txn_id"]] = tr

    df = pd.DataFrame(events)
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    df["produced_at"] = pd.to_datetime(df["produced_at"], utc=True)

    # Simulate per-user stateful streaming evaluation across two sequential micro-batches
    midpoint = len(df) // 2
    user_states: dict[str, UserFraudState] = {}
    flagged_reasons: set[str] = set()
    flagged_ids: set[str] = set()

    for batch_df in (df.iloc[:midpoint], df.iloc[midpoint:]):
        for user_id, user_pdf in batch_df.groupby("user_id"):
            state = user_states.get(user_id, UserFraudState())
            out_pdf, new_state, _ = evaluate_user_dataframe(user_pdf, state, RuleConfig())
            user_states[user_id] = new_state

            flagged_rows = out_pdf[out_pdf["is_flagged"]]
            for _, row in flagged_rows.iterrows():
                flagged_ids.add(row["txn_id"])
                for r in row["reasons"].split(","):
                    if r:
                        flagged_reasons.add(r)

    assert BURST_REASON in flagged_reasons
    assert FAILED_PAYMENTS_REASON in flagged_reasons
    assert ABNORMAL_AMOUNT_REASON in flagged_reasons

    # Confirm strong precision (>75%); remaining FPs come from borderline 4-txn noise + normal txns trailing a burst
    true_positives = sum(1 for tid in flagged_ids if truth_by_id[tid]["is_fraud"])
    precision = true_positives / len(flagged_ids)
    assert precision >= 0.75
