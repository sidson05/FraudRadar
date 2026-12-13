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
