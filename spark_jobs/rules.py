"""Pure-Python stateful fraud rule engine (shared by streaming and batch/unit tests)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from .config import RuleConfig

BURST_REASON = "BURST"
FAILED_PAYMENTS_REASON = "REPEATED_FAILED_PAYMENTS"
ABNORMAL_AMOUNT_REASON = "ABNORMAL_AMOUNT"


@dataclass
class UserFraudState:
    """Bounded per-user state storing recent 2-min events and running spend baseline."""

    recent_txns: list[tuple[int, int]] = field(default_factory=list)  # [(event_ms, is_failed)]
    txn_count: int = 0
    running_avg_amount: float = 0.0

    def to_spark_tuple(self) -> tuple[str, int, float]:
        return (json.dumps(self.recent_txns), int(self.txn_count), float(self.running_avg_amount))

    @classmethod
    def from_spark_tuple(cls, values: tuple[str, int, float]) -> UserFraudState:
        raw_recent, txn_count, running_avg = values
        parsed = json.loads(raw_recent) if raw_recent else []
        recent_txns = [(int(ts), int(failed)) for ts, failed in parsed]
        return cls(
            recent_txns=recent_txns,
            txn_count=int(txn_count),
            running_avg_amount=float(running_avg),
        )


def evaluate_user_transaction(
    state: UserFraudState,
    txn_event_ms: int,
    amount: float,
    payment_status: str,
    cfg: RuleConfig | None = None,
) -> tuple[UserFraudState, list[str]]:
    """Evaluate burst, repeated-failure, and abnormal-amount rules for one user event."""
    rule_cfg = cfg or RuleConfig()
    is_failed = 1 if payment_status == "FAILED" else 0

    recent = list(state.recent_txns)
    recent.append((txn_event_ms, is_failed))

    latest_ts = max(ts for ts, _ in recent)
    prune_cutoff = latest_ts - rule_cfg.window_ms
    recent = [(ts, failed) for ts, failed in recent if ts >= prune_cutoff]

    window_start = txn_event_ms - rule_cfg.window_ms
    in_window = [failed for ts, failed in recent if window_start <= ts <= txn_event_ms]

    reasons: list[str] = []
    if len(in_window) >= rule_cfg.burst_threshold:
        reasons.append(BURST_REASON)

    if is_failed and sum(in_window) >= rule_cfg.failed_threshold:
        reasons.append(FAILED_PAYMENTS_REASON)

    abnormal_triggered = (
        state.txn_count >= rule_cfg.min_history_for_avg
        and state.running_avg_amount > 0.0
        and amount > rule_cfg.abnormal_multiplier * state.running_avg_amount
    )
    if abnormal_triggered:
        reasons.append(ABNORMAL_AMOUNT_REASON)

    # Protect baseline average from being poisoned by an abnormal fraud spike
    if abnormal_triggered:
        new_count = state.txn_count
        new_avg = state.running_avg_amount
    else:
        new_count = state.txn_count + 1
        new_avg = state.running_avg_amount + (amount - state.running_avg_amount) / new_count

    updated = UserFraudState(
        recent_txns=recent,
        txn_count=new_count,
        running_avg_amount=new_avg,
    )
    return updated, reasons
