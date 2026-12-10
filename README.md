# FraudRadar — Real-Time Fraud Detection Pipeline (Kafka + PySpark + PostgreSQL + FastAPI)

Real-time streaming fraud detection pipeline ingesting synthetic e-commerce transactions into Apache Kafka (KRaft mode), detecting burst, repeated-failure, and abnormal-amount patterns via PySpark Structured Streaming, persisting alerts to PostgreSQL, and serving results through FastAPI.

## Project Structure

```text
fraud-pipeline/
├── docker-compose.yml
├── .env.example
├── producer/          # High-throughput event generator (Phase 2)
├── spark_jobs/        # Streaming & batch Spark jobs + rules (Phase 3)
├── api/               # FastAPI service
├── sql/               # PostgreSQL schema & indexes
├── evaluation/        # Throughput, latency & precision/recall scripts (Phase 5)
├── tests/             # Rule unit tests (Phase 6)
└── README.md
```

## Quick Start (Phase 1 Infrastructure)

1. Optionally copy `.env.example` to `.env`:
   ```bash
   cp .env.example .env
   ```
2. Start Kafka (KRaft), topic initialization (`transactions`, 3 partitions), PostgreSQL, Spark, and FastAPI:
   ```bash
   docker-compose up -d --build
   ```
3. Verify services:
   - **FastAPI health check:** `http://localhost:8000/health`
   - **Kafka topic check:**
     ```bash
     docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic transactions
     ```
   - **Postgres schema check:**
     ```bash
     docker exec fraud-postgres psql -U fraud_user -d fraud_db -c "\dt"
     ```

## Phase 2: High-Throughput Event Producer

The producer pre-generates pools of users (with baseline average spend), merchants, and cities at startup, then emits calibrated normal traffic, ~5% out-of-order `event_time` jitter, borderline noise, and ~2.5% fraudulent transactions across three patterns (`BURST`, `REPEATED_FAILED_PAYMENTS`, `ABNORMAL_AMOUNT`) while writing hidden labels to `ground_truth.jsonl`.

### Run via Docker Compose (against Kafka)

```bash
# 1K events/sec for 120 seconds
docker-compose run --rm producer python -u -m producer.producer --rate 1000 --duration 120

# 5K events/sec for 120 seconds
docker-compose run --rm producer python -u -m producer.producer --rate 5000 --duration 120

# 10K events/sec for 120 seconds (also mirror raw events for Phase 5 batch baseline)
docker-compose run --rm producer python -u -m producer.producer --rate 10000 --duration 120 --events-out-path /evaluation/events.jsonl
```

### Local Dry-Run & Unit Tests

```bash
pytest -v tests/test_producer.py
python -m producer.producer --dry-run --rate 10000 --total-events 20000 --ground-truth-path evaluation/ground_truth.jsonl
```

## Phase 3: Spark Structured Streaming Job

The Spark job reads JSON events from Kafka (`transactions`), parses an explicit schema, applies a 2-minute `event_time` watermark, and evaluates all three fraud rules in a single pass per `user_id` via `applyInPandasWithState` (`RocksDBStateStoreProvider` + `EventTimeTimeout`):

- **`BURST`**: `>= 5` transactions for a user within a 2-minute sliding window.
- **`REPEATED_FAILED_PAYMENTS`**: `>= 3` `FAILED` payments for a user within 2 minutes.
- **`ABNORMAL_AMOUNT`**: `amount > 10x` the user's running baseline average (after `>= 3` historical transactions; spikes do not poison the baseline).

Flagged transactions and per-batch totals are idempotently persisted to PostgreSQL (`COPY` + `ON CONFLICT (txn_id) DO NOTHING`), clean transactions are written to Parquet, and `StreamingQueryProgress` metrics are logged to `evaluation/streaming_metrics.jsonl`.

```bash
# Runs automatically with `docker-compose up -d --build` (Spark UI at http://localhost:4040)
# Console-only smoke test inside the Spark container:
docker exec -it fraud-spark /opt/spark/bin/spark-submit --master local[*] /app/spark_jobs/streaming_job.py --console-only

# Run Phase 3 unit tests:
pytest -v tests/test_rules.py tests/test_postgres_sink.py
```
