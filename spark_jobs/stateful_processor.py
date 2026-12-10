"""PySpark applyInPandasWithState handler for per-user stateful fraud evaluation."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable, Iterator

import pandas as pd

from .config import RuleConfig
from .rules import UserFraudState, evaluate_user_transaction

OUTPUT_COLUMNS = [
    "txn_id",
    "user_id",
    "amount",
    "payment_status",
    "merchant",
    "city",
    "event_time",
    "produced_at",
    "is_flagged",
    "reasons",
    "flagged_at",
]


def _to_epoch_ms(ts_series: pd.Series) -> list[int]:
    utc_series = pd.to_datetime(ts_series, utc=True)
    return (utc_series.astype("int64") // 1_000_000).tolist()


def evaluate_user_dataframe(
    pdf: pd.DataFrame,
    state: UserFraudState,
    rule_cfg: RuleConfig | None = None,
    flagged_at_utc: datetime | None = None,
) -> tuple[pd.DataFrame, UserFraudState, int]:
    """Evaluate a micro-batch DataFrame for a single user and return (out_df, new_state, latest_ms)."""
    cfg = rule_cfg or RuleConfig()
    if pdf.empty:
        return pd.DataFrame(columns=OUTPUT_COLUMNS), state, 0

    sorted_pdf = pdf.sort_values("event_time", kind="mergesort").reset_index(drop=True)
    event_ms_list = _to_epoch_ms(sorted_pdf["event_time"])
    now_naive_utc = (flagged_at_utc or datetime.now(timezone.utc)).replace(tzinfo=None)

    is_flagged_col: list[bool] = []
    reasons_col: list[str] = []
    flagged_at_col: list[datetime | None] = []
    latest_ms = 0

    current_state = state
    for idx, row in sorted_pdf.iterrows():
        txn_ms = event_ms_list[idx]
        latest_ms = max(latest_ms, txn_ms)
        current_state, reasons = evaluate_user_transaction(
            state=current_state,
            txn_event_ms=txn_ms,
            amount=float(row["amount"]),
            payment_status=str(row["payment_status"]),
            cfg=cfg,
        )
        flagged = len(reasons) > 0
        is_flagged_col.append(flagged)
        reasons_col.append(",".join(reasons))
        flagged_at_col.append(now_naive_utc if flagged else None)

    out_pdf = pd.DataFrame(
        {
            "txn_id": sorted_pdf["txn_id"],
            "user_id": sorted_pdf["user_id"],
            "amount": sorted_pdf["amount"].astype("float64"),
            "payment_status": sorted_pdf["payment_status"],
            "merchant": sorted_pdf["merchant"],
            "city": sorted_pdf["city"],
            "event_time": pd.to_datetime(sorted_pdf["event_time"]).dt.tz_localize(None),
            "produced_at": pd.to_datetime(sorted_pdf["produced_at"]).dt.tz_localize(None),
            "is_flagged": pd.Series(is_flagged_col, dtype="bool"),
            "reasons": pd.Series(reasons_col, dtype="object"),
            "flagged_at": pd.to_datetime(pd.Series(flagged_at_col), errors="coerce"),
        }
    )
    return out_pdf, current_state, latest_ms


def process_user_group(
    _key: tuple[str],
    pdf_iter: Iterable[pd.DataFrame],
    state,
) -> Iterator[pd.DataFrame]:
    """Spark GroupState mapper for applyInPandasWithState with EventTimeTimeout."""
    cfg = RuleConfig()
    if state.hasTimedOut:
        state.remove()
        return

    user_state = (
        UserFraudState.from_spark_tuple(state.get)
        if state.exists
        else UserFraudState()
    )

    chunks = [chunk for chunk in pdf_iter if not chunk.empty]
    if not chunks:
        return

    combined = pd.concat(chunks, ignore_index=True)
    out_pdf, updated_state, latest_ms = evaluate_user_dataframe(combined, user_state, cfg)
    state.update(updated_state.to_spark_tuple())
    if latest_ms > 0:
        try:
            watermark_ms = max(0, state.getCurrentWatermarkMs())
        except Exception:
            watermark_ms = 0
        state.setTimeoutTimestamp(max(latest_ms, watermark_ms) + cfg.state_timeout_ms)

    yield out_pdf
