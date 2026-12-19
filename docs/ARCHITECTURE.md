# FraudRadar Architecture & Design Trade-offs

## End-to-End Data Flow

1. **Event Generation (`producer/`)**
   - Pre-generates `3,000` user profiles (with baseline average spend), `200` merchants, and `50` cities at startup so `Faker` never executes in the hot loop.
   - Serializes events with `orjson` and publishes to Kafka topic `transactions` (3 partitions, keyed by `user_id` via `confluent-kafka` with `linger.ms=10`, `lz4` compression).
   - Writes hidden labels (`txn_id`, `is_fraud`, `injected_reason`, `event_time`) strictly to `ground_truth.jsonl`—never to Kafka.

2. **Streaming Fraud Engine (`spark_jobs/`)**
   - Parses Kafka JSON values using an explicit `KAFKA_EVENT_SCHEMA` (`event_time` and `produced_at` converted to UTC `TimestampType`).
   - Applies `withWatermark("event_time", "2 minutes")` to bound late data and enable state eviction.
   - Groups by `user_id` and executes `applyInPandasWithState` backed by `RocksDBStateStoreProvider` and `GroupStateTimeout.EventTimeTimeout`.
   - Evaluates all three rules in a single pass per transaction while preserving `txn_id` and avoiding sliding-window duplicate alerts:
     - **Burst:** `>= 5` transactions within trailing 2 minutes.
     - **Repeated Failed Payments:** `>= 3` `FAILED` transactions within trailing 2 minutes (only flagged when the current event is `FAILED`).
     - **Abnormal Amount:** `amount > 10x` running baseline mean after `>= 3` historical transactions. Flagged spikes do not update the running average, preventing baseline poisoning.

3. **Idempotent Persistence (`spark_jobs/postgres_sink.py` & `sql/init.sql`)**
   - `foreachBatch` provides at-least-once semantics. Flagged rows are loaded via `psycopg` `COPY` into a temp staging table and merged with `INSERT ... ON CONFLICT (txn_id) DO NOTHING`.
   - Micro-batch totals (`total_rows`, `flagged_rows`) are upserted into `batch_metrics` so `/stats` reports fraud rate without scanning clean Parquet files.
   - Clean transactions are appended to Parquet (`CLEAN_TXNS_PARQUET_DIR`) to keep PostgreSQL writes fast under high throughput.

4. **Serving Layer (`api/`)**
   - FastAPI serves `/health`, `/flagged` (paginated + filterable by `user_id` or `reason`), `/flagged/{txn_id}`, and `/stats` (backed by `v_fraud_reason_counts` and `PERCENTILE_CONT(0.95)` latency calculation).

5. **Batch Baseline & Evaluation (`spark_jobs/batch_baseline.py`, `evaluation/`)**
   - `batch_baseline.py` runs the exact same `evaluate_user_dataframe` rule logic across static JSONL dumps (`--engine spark` or `--engine python`) to measure rule parity (`Jaccard` & `% overlap`) and wall-clock runtime against real-time streaming.
   - **High-rate Poisson user sizing:** At 5K–10K events/sec, a fixed 3,000-user pool causes normal traffic to collide inside the 2-minute `BURST >= 5` window ($\lambda = 120 \cdot R / U$). Scaling `--num-users` proportionally (`10x–20x` the event rate) keeps normal collision rates negligible (`>98.5%` precision in dry-run benchmarks).
   - **Causal streaming recall:** Burst and failed-payment sequences are labeled across all events in the injected sequence (`5–7` and `3–5`), while causal real-time detection flags transactions once the window crosses the threshold (events `5+` / `3+`), explaining why per-event recall sits around `~40–44%` while sequence-level detection is near `100%`.
