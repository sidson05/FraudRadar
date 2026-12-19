"""Idempotent PostgreSQL COPY/upsert and Parquet sink for foreachBatch."""

from __future__ import annotations

from collections.abc import Iterable, Sequence

from .config import StreamingConfig

_CREATE_STAGING_SQL = """
CREATE TEMP TABLE IF NOT EXISTS _flagged_stage (
    txn_id TEXT,
    user_id TEXT,
    amount DOUBLE PRECISION,
    reasons TEXT,
    event_time TIMESTAMPTZ,
    produced_at TIMESTAMPTZ,
    flagged_at TIMESTAMPTZ
) ON COMMIT DROP;
"""

_COPY_STAGE_SQL = (
    "COPY _flagged_stage (txn_id, user_id, amount, reasons, event_time, produced_at, flagged_at) "
    "FROM STDIN"
)

_UPSERT_FLAGGED_SQL = """
INSERT INTO flagged_transactions (
    txn_id, user_id, amount, reasons, event_time, produced_at, flagged_at
)
SELECT txn_id, user_id, amount, reasons, event_time, produced_at, flagged_at
FROM _flagged_stage
ON CONFLICT (txn_id) DO NOTHING;
"""

_UPSERT_METRICS_SQL = """
INSERT INTO batch_metrics (batch_id, total_rows, flagged_rows)
VALUES (%s, %s, %s)
ON CONFLICT (batch_id) DO UPDATE
SET total_rows = EXCLUDED.total_rows,
    flagged_rows = EXCLUDED.flagged_rows,
    recorded_at = NOW();
"""


def persist_batch_to_postgres(
    conn,
    batch_id: int,
    total_rows: int,
    flagged_rows: Sequence[tuple],
) -> None:
    """Persist flagged rows via COPY + ON CONFLICT DO NOTHING and upsert batch metrics."""
    with conn.cursor() as cur:
        if flagged_rows:
            cur.execute(_CREATE_STAGING_SQL)
            with cur.copy(_COPY_STAGE_SQL) as copy:
                for row in flagged_rows:
                    copy.write_row(row)
            cur.execute(_UPSERT_FLAGGED_SQL)

        cur.execute(_UPSERT_METRICS_SQL, (int(batch_id), int(total_rows), len(flagged_rows)))
    conn.commit()


def rows_to_flagged_tuples(rows: Iterable) -> list[tuple]:
    """Convert Spark Row objects from flagged DataFrame into ordered Postgres tuples."""
    return [
        (
            r.txn_id,
            r.user_id,
            float(r.amount),
            r.reasons,
            r.event_time,
            r.produced_at,
            r.flagged_at,
        )
        for r in rows
    ]


class ForeachBatchWriter:
    """Writes flagged transactions & metrics to Postgres and clean transactions to Parquet."""

    def __init__(self, config: StreamingConfig) -> None:
        self.config = config
        self._conn = None

    def _get_connection(self):
        import psycopg

        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.config.postgres_dsn)
        return self._conn

    def write_batch(self, batch_df, batch_id: int) -> None:
        from pyspark.sql import functions as F

        if batch_df.isEmpty():
            return

        batch_df.persist()
        try:
            total_rows = batch_df.count()
            flagged_df = batch_df.filter(F.col("is_flagged") == True)  # noqa: E712
            clean_df = batch_df.filter(F.col("is_flagged") == False).drop(  # noqa: E712
                "is_flagged", "reasons", "flagged_at"
            )

            collected_flagged = flagged_df.select(
                "txn_id",
                "user_id",
                "amount",
                "reasons",
                "event_time",
                "produced_at",
                "flagged_at",
            ).collect()
            flagged_tuples = rows_to_flagged_tuples(collected_flagged)

            try:
                conn = self._get_connection()
                persist_batch_to_postgres(conn, batch_id, total_rows, flagged_tuples)
            except Exception:
                # Reset broken connection so next retry reconnects cleanly
                if self._conn is not None and not self._conn.closed:
                    self._conn.close()
                self._conn = None
                raise

            if total_rows > len(flagged_tuples):
                clean_df.write.mode("append").parquet(self.config.clean_parquet_dir)
        finally:
            batch_df.unpersist()

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
            self._conn = None
