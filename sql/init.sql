-- Database initialization for Real-Time Fraud Detection Pipeline

CREATE TABLE IF NOT EXISTS flagged_transactions (
    txn_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    amount DOUBLE PRECISION NOT NULL,
    reasons TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    produced_at TIMESTAMPTZ NOT NULL,
    flagged_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_flagged_transactions_flagged_at
    ON flagged_transactions (flagged_at DESC);

CREATE INDEX IF NOT EXISTS idx_flagged_transactions_user_id
    ON flagged_transactions (user_id);

CREATE INDEX IF NOT EXISTS idx_flagged_transactions_reasons
    ON flagged_transactions (reasons);

-- Tracks per-micro-batch totals so /stats can compute fraud rate without scanning Parquet
CREATE TABLE IF NOT EXISTS batch_metrics (
    batch_id BIGINT PRIMARY KEY,
    total_rows INTEGER NOT NULL,
    flagged_rows INTEGER NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_batch_metrics_recorded_at
    ON batch_metrics (recorded_at DESC);

-- Unnests comma-separated rule reasons for per-rule aggregations
CREATE OR REPLACE VIEW v_fraud_reason_counts AS
SELECT
    TRIM(reason) AS reason,
    COUNT(*)::BIGINT AS count
FROM flagged_transactions,
     LATERAL unnest(string_to_array(reasons, ',')) AS reason
WHERE TRIM(reason) <> ''
GROUP BY TRIM(reason);
