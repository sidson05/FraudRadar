"""PostgreSQL read queries for flagged transactions and aggregate pipeline stats."""

from __future__ import annotations

from datetime import datetime

from .schemas import FlaggedTransaction, StatsResponse

_FLAGGED_SELECT = """
SELECT txn_id, user_id, amount, reasons, event_time, produced_at, flagged_at
FROM flagged_transactions
"""

_GET_BY_ID_SQL = _FLAGGED_SELECT + "WHERE txn_id = %s;"

_STATS_SUMMARY_SQL = """
SELECT
    COALESCE((SELECT SUM(total_rows) FROM batch_metrics), 0)::BIGINT AS total_processed,
    COALESCE((SELECT COUNT(*) FROM batch_metrics), 0)::BIGINT AS batches_processed,
    COUNT(*)::BIGINT AS total_flagged,
    AVG(EXTRACT(EPOCH FROM (flagged_at - produced_at)) * 1000.0) AS avg_latency_ms,
    PERCENTILE_CONT(0.95) WITHIN GROUP (
        ORDER BY EXTRACT(EPOCH FROM (flagged_at - produced_at)) * 1000.0
    ) AS p95_latency_ms
FROM flagged_transactions;
"""

_STATS_REASONS_SQL = """
SELECT reason, count
FROM v_fraud_reason_counts
ORDER BY count DESC, reason ASC;
"""


def _split_reasons(reasons: str) -> list[str]:
    return [r.strip() for r in reasons.split(",") if r.strip()]


def _compute_latency_ms(produced_at: datetime, flagged_at: datetime) -> float:
    return round((flagged_at - produced_at).total_seconds() * 1000.0, 2)


def _row_to_flagged(row: tuple) -> FlaggedTransaction:
    txn_id, user_id, amount, reasons, event_time, produced_at, flagged_at = row
    return FlaggedTransaction(
        txn_id=txn_id,
        user_id=user_id,
        amount=float(amount),
        reasons=reasons,
        reason_list=_split_reasons(reasons),
        event_time=event_time,
        produced_at=produced_at,
        flagged_at=flagged_at,
        detection_latency_ms=_compute_latency_ms(produced_at, flagged_at),
    )


def check_db_health(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT 1;")
        cur.fetchone()


def list_flagged_transactions(
    conn,
    limit: int = 50,
    offset: int = 0,
    user_id: str | None = None,
    reason: str | None = None,
) -> list[FlaggedTransaction]:
    clauses: list[str] = []
    params: list[object] = []

    if user_id:
        clauses.append("user_id = %s")
        params.append(user_id)
    if reason:
        clauses.append("%s = ANY(string_to_array(reasons, ','))")
        params.append(reason.strip())

    where_sql = f"WHERE {' AND '.join(clauses)}\n" if clauses else ""
    sql = (
        f"{_FLAGGED_SELECT}"
        f"{where_sql}"
        "ORDER BY flagged_at DESC, txn_id ASC\n"
        "LIMIT %s OFFSET %s;"
    )
    params.extend([limit, offset])

    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        rows = cur.fetchall()
    return [_row_to_flagged(row) for row in rows]


def get_flagged_transaction(conn, txn_id: str) -> FlaggedTransaction | None:
    with conn.cursor() as cur:
        cur.execute(_GET_BY_ID_SQL, (txn_id,))
        row = cur.fetchone()
    return _row_to_flagged(row) if row is not None else None


def get_fraud_stats(conn) -> StatsResponse:
    with conn.cursor() as cur:
        cur.execute(_STATS_SUMMARY_SQL)
        summary = cur.fetchone()
        cur.execute(_STATS_REASONS_SQL)
        reason_rows = cur.fetchall()

    total_processed, batches_processed, total_flagged, avg_lat, p95_lat = summary
    total_processed = int(total_processed or 0)
    total_flagged = int(total_flagged or 0)
    batches_processed = int(batches_processed or 0)

    fraud_rate = (
        round((total_flagged / total_processed) * 100.0, 3)
        if total_processed > 0
        else 0.0
    )
    counts_per_reason = {str(r): int(c) for r, c in reason_rows}

    return StatsResponse(
        total_processed=total_processed,
        total_flagged=total_flagged,
        fraud_rate_pct=fraud_rate,
        batches_processed=batches_processed,
        counts_per_reason=counts_per_reason,
        avg_latency_ms=round(float(avg_lat), 2) if avg_lat is not None else None,
        p95_latency_ms=round(float(p95_lat), 2) if p95_lat is not None else None,
    )
