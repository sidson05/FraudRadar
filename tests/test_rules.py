"""Unit tests for Phase 3 stateful fraud rules and Pandas GroupState processor."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

from spark_jobs.config import RuleConfig
from spark_jobs.rules import (
    ABNORMAL_AMOUNT_REASON,
    BURST_REASON,
    FAILED_PAYMENTS_REASON,
    UserFraudState,
    evaluate_user_transaction,
)
from spark_jobs.schemas import STATE_SCHEMA
from spark_jobs.stateful_processor import evaluate_user_dataframe, process_user_group


def _ms(seconds: int) -> int:
    return 1_765_000_000_000 + seconds * 1000


def test_burst_boundary_and_window_pruning() -> None:
    cfg = RuleConfig()
    state = UserFraudState()

    for sec in (0, 20, 40, 60):
        state, reasons = evaluate_user_transaction(state, _ms(sec), 25.0, "SUCCESS", cfg)
        assert reasons == []

    # 5th transaction within 2 minutes triggers BURST
    state, reasons = evaluate_user_transaction(state, _ms(90), 25.0, "SUCCESS", cfg)
    assert reasons == [BURST_REASON]

    # Reset and verify 5th transaction at 121s (outside 2-min window of sec=0) is clean
    state2 = UserFraudState()
    for sec in (0, 30, 60, 90):
        state2, reasons = evaluate_user_transaction(state2, _ms(sec), 25.0, "SUCCESS", cfg)
        assert reasons == []
    state2, reasons = evaluate_user_transaction(state2, _ms(121), 25.0, "SUCCESS", cfg)
    assert reasons == []


def test_failed_payments_rule_does_not_bleed_into_success_txn() -> None:
    cfg = RuleConfig()
    state = UserFraudState()

    state, r1 = evaluate_user_transaction(state, _ms(10), 20.0, "FAILED", cfg)
    state, r2 = evaluate_user_transaction(state, _ms(20), 20.0, "FAILED", cfg)
    assert r1 == []
    assert r2 == []

    # 3rd FAILED within 2 min triggers REPEATED_FAILED_PAYMENTS
    state, r3 = evaluate_user_transaction(state, _ms(30), 20.0, "FAILED", cfg)
    assert r3 == [FAILED_PAYMENTS_REASON]

    # Subsequent SUCCESS event (4th in window) is clean, not tagged as FAILED fraud
    state, r4 = evaluate_user_transaction(state, _ms(40), 20.0, "SUCCESS", cfg)
    assert r4 == []


def test_abnormal_amount_cold_start_threshold_and_baseline_protection() -> None:
    cfg = RuleConfig()
    state = UserFraudState()

    # Cold-start: < 3 transactions must not trigger ABNORMAL_AMOUNT even on large spike
    state, r1 = evaluate_user_transaction(state, _ms(0), 50.0, "SUCCESS", cfg)
    state, r2 = evaluate_user_transaction(state, _ms(10), 50.0, "SUCCESS", cfg)
    assert r1 == []
    assert r2 == []

    state, r3 = evaluate_user_transaction(state, _ms(20), 50.0, "SUCCESS", cfg)
    assert r3 == []
    assert state.txn_count == 3
    assert state.running_avg_amount == 50.0

    # Exactly 10x (500.0) is not > 10x; note it updates baseline slightly
    state, r_exact = evaluate_user_transaction(state, _ms(300), 500.0, "SUCCESS", cfg)
    assert r_exact == []

    # Fresh baseline at 50.0 -> 501.0 (> 10x) triggers and must NOT poison baseline
    clean_state = UserFraudState(txn_count=3, running_avg_amount=50.0)
    clean_state, r_spike = evaluate_user_transaction(clean_state, _ms(300), 501.0, "SUCCESS", cfg)
    assert r_spike == [ABNORMAL_AMOUNT_REASON]
    assert clean_state.running_avg_amount == 50.0
    assert clean_state.txn_count == 3

    # A second spike is still caught because baseline remained 50.0
    _, r_spike2 = evaluate_user_transaction(clean_state, _ms(600), 550.0, "SUCCESS", cfg)
    assert r_spike2 == [ABNORMAL_AMOUNT_REASON]


def test_multi_rule_combination() -> None:
    cfg = RuleConfig()
    state = UserFraudState(
        recent_txns=[(_ms(0), 1), (_ms(10), 1), (_ms(20), 0), (_ms(30), 0)],
        txn_count=4,
        running_avg_amount=40.0,
    )
    _, reasons = evaluate_user_transaction(state, _ms(40), 500.0, "FAILED", cfg)
    assert reasons == [BURST_REASON, FAILED_PAYMENTS_REASON, ABNORMAL_AMOUNT_REASON]


def test_evaluate_user_dataframe_sorts_out_of_order_microbatch() -> None:
    t0 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    # Deliberately out of order in the micro-batch; 5th chronological event is at t0+40s
    rows = [
        {
            "txn_id": f"t_{idx}",
            "user_id": "user_00001",
            "amount": 25.0,
            "payment_status": "SUCCESS",
            "merchant": "M1",
            "city": "Mumbai",
            "event_time": t0 + timedelta(seconds=sec),
            "produced_at": t0 + timedelta(seconds=45),
        }
        for idx, sec in enumerate([40, 10, 30, 0, 20])
    ]
    pdf = pd.DataFrame(rows)
    out_pdf, new_state, latest_ms = evaluate_user_dataframe(pdf, UserFraudState())

    assert len(out_pdf) == 5
    assert list(out_pdf["txn_id"]) == ["t_3", "t_1", "t_4", "t_2", "t_0"]
    assert list(out_pdf["is_flagged"]) == [False, False, False, False, True]
    assert out_pdf.iloc[4]["reasons"] == BURST_REASON
    assert new_state.txn_count == 5
    assert latest_ms > 0


def test_group_state_update_and_timeout_removal() -> None:
    t0 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    watermark_ms = int((t0 + timedelta(minutes=10)).timestamp() * 1000)

    state = GroupState(
        optionalValue=None,
        batchProcessingTimeMs=watermark_ms,
        eventTimeWatermarkMs=watermark_ms,
        timeoutConf=GroupStateTimeout.EventTimeTimeout,
        hasTimedOut=False,
        watermarkPresent=True,
        defined=False,
        updated=False,
        removed=False,
        timeoutTimestamp=-1,
        keyAsUnsafe=b"user_00001",
        valueSchema=STATE_SCHEMA,
    )
    pdf = pd.DataFrame(
        [
            {
                "txn_id": "tx1",
                "user_id": "user_00001",
                "amount": 30.0,
                "payment_status": "SUCCESS",
                "merchant": "M1",
                "city": "Delhi",
                "event_time": t0,  # older than watermark: timeout must still be >= watermark!
                "produced_at": t0,
            }
        ]
    )
    outputs = list(process_user_group(("user_00001",), [pdf], state))
    assert len(outputs) == 1
    assert state.exists
    assert state._timeout_timestamp >= watermark_ms

    # Now simulate timeout firing
    timed_out_state = GroupState(
        optionalValue=SimpleNamespace(__iter__=lambda self: iter(state.get)),
        batchProcessingTimeMs=watermark_ms + 400_000,
        eventTimeWatermarkMs=watermark_ms + 400_000,
        timeoutConf=GroupStateTimeout.EventTimeTimeout,
        hasTimedOut=True,
        watermarkPresent=True,
        defined=True,
        updated=False,
        removed=False,
        timeoutTimestamp=watermark_ms + 300_000,
        keyAsUnsafe=b"user_00001",
        valueSchema=STATE_SCHEMA,
    )
    timed_out_outputs = list(process_user_group(("user_00001",), [], timed_out_state))
    assert timed_out_outputs == []
    assert not timed_out_state.exists
