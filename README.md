# FraudRadar — Real-Time Fraud Detection Pipeline

[![FraudRadar CI](https://github.com/sidson05/FraudRadar/actions/workflows/ci.yml/badge.svg)](https://github.com/sidson05/FraudRadar/actions/workflows/ci.yml)

End-to-end streaming fraud detection pipeline ingesting synthetic e-commerce transactions into **Apache Kafka (KRaft mode)**, evaluating stateful fraud rules in **PySpark Structured Streaming** (`applyInPandasWithState` + RocksDB state store), persisting alerts idempotently to **PostgreSQL**, archiving clean events to **Parquet**, and serving real-time analytics through **FastAPI**.

## Architecture

```mermaid
flowchart LR
    P["Producer (confluent-kafka + orjson)"] -->|"JSON events (keyed by user_id)"| K["Apache Kafka KRaft (topic: transactions, 3 partitions)"]
    P -.->|"Hidden labels"| GT["ground_truth.jsonl"]
    K --> S["PySpark Structured Streaming (2m watermark + RocksDB applyInPandasWithState)"]
    S -->|"COPY + ON CONFLICT DO NOTHING"| PG["PostgreSQL (flagged_transactions, batch_metrics)"]
    S -->|"Append"| PQ["Parquet (clean_transactions)"]
    S -->|"StreamingQueryProgress"| ML["streaming_metrics.jsonl"]
    PG --> API["FastAPI (/health, /flagged, /stats)"]
```

For deeper design rationale (why `applyInPandasWithState`, baseline-poisoning protection, and `COPY` upsert idempotency), see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Project Structure

```text
fraud-pipeline/
├── .github/workflows/ci.yml   # GitHub Actions CI (pytest + compose config)
├── docker-compose.yml         # Kafka (KRaft), topic init, Postgres, Spark, FastAPI, Producer
├── Makefile                   # Shortcuts for stack, producer loads, and tests
├── pyproject.toml             # Pytest & Ruff configuration
├── producer/                  # High-throughput event generator (1K–10K+ events/sec)
├── spark_jobs/                # PySpark Structured Streaming job, schemas, rules & sinks
├── api/                       # FastAPI service (/health, /flagged, /flagged/{txn_id}, /stats)
├── sql/init.sql               # Postgres tables, indexes & v_fraud_reason_counts view
├── scripts/smoke_check.py     # Live HTTP health & stats verification script
├── docs/                      # Architecture deep-dive & demo/resume notes
├── evaluation/                # Throughput, latency, precision/recall & benchmark scripts
└── tests/                     # Unit & producer-to-rule-engine tests
```

## Fraud Detection Rules

Evaluated per `user_id` in chronological event-time order with a 2-minute watermark:

| Rule | Trigger Condition | Design Detail |
|---|---|---|
| `BURST` | `>= 5` transactions within trailing 2 minutes | Evaluated per event without sliding-window duplicate alerts |
| `REPEATED_FAILED_PAYMENTS` | `>= 3` `FAILED` payments within trailing 2 minutes | Only flags `FAILED` transactions; subsequent `SUCCESS` events are not mislabeled |
| `ABNORMAL_AMOUNT` | `amount > 10x` user's running baseline average | Requires `>= 3` prior txns; flagged spikes do not update the baseline average |

## Quick Start

1. **Configure environment (optional):**
   ```bash
   cp .env.example .env
   ```
2. **Start infrastructure & streaming job** (ensure Docker Desktop has 6–8 GB RAM allocated):
   ```bash
   make up
   # or: docker compose up -d --build
   ```
3. **Run the event producer** (at 1K, 5K, or 10K events/sec):
   ```bash
   make produce-1k
   # make produce-5k
   # make produce-10k
   ```
4. **Inspect Spark UI, FastAPI docs, and live stats:**
   - Spark Streaming UI: `http://localhost:4040`
   - FastAPI Swagger UI: `http://localhost:8000/docs`
   - Live smoke check: `make smoke` (or `curl http://localhost:8000/stats`)

## API Endpoints

- `GET /health` — PostgreSQL connectivity check
- `GET /flagged?limit=50&offset=0&user_id=...&reason=...` — Recent flagged transactions with `detection_latency_ms`
- `GET /flagged/{txn_id}` — Single flagged transaction lookup
- `GET /stats` — Total processed events, fraud rate %, counts per rule (`v_fraud_reason_counts`), average & p95 latency

## Verification & Benchmarks

### Verified Local Checks
- **Lint & Tests (`make lint && make test`):** `ruff check .` (0 errors) and `pytest -v` (**38 passing tests** covering producer fraud calibration, rate limiting, rule boundaries, `GroupState` timeouts, Postgres `COPY` idempotency, FastAPI endpoints, batch baseline, evaluation metrics, and producer-to-rule-engine parity).
- **Local producer dry-run throughput (`--dry-run`):**
  - Unthrottled (`--rate 0`, 50,000 events): **33,027.2 events/sec** (2.662% fraud)
  - 10K target (`--rate 10000`, 20,000 events): **9,417.9 events/sec** (2.63% fraud)
- **Offline multi-rate batch baseline benchmark (`make benchmark-dry`, 1s per tier with scaled user pools):**
  - `1,000/s` (actual `994.0/s`): **100.00%** precision / **42.86%** per-event causal recall
  - `5,000/s` (actual `4,992.0/s`): **98.68%** precision / **43.35%** per-event causal recall
  - `10,000/s` (actual `9,718.5/s`): **98.59%** precision / **40.46%** per-event causal recall

### Live Docker Benchmark Results (Phase 5 Evaluation)

Run the automated 1K / 5K / 10K benchmark suite against the running Docker Compose stack, or run the daily batch Spark baseline for parity & wall-clock comparison:

```bash
# Run full 1K, 5K, and 10K events/sec benchmarks and generate evaluation/RESULTS.md
make benchmark-docker

# Or run the batch baseline & evaluator individually:
make batch-baseline
make evaluate

# Offline dry-run benchmark (no Docker required):
make benchmark-dry
```

| Target Rate | Sustained Processed/sec | p50 Latency | p95 Latency | p99 Latency | Precision / Recall |
|---:|---:|---:|---:|---:|---:|
| 1,000/s | _Pending live Docker run_ | _Pending_ | _Pending_ | _Pending_ | _Pending_ |
| 5,000/s | _Pending live Docker run_ | _Pending_ | _Pending_ | _Pending_ | _Pending_ |
| 10,000/s | _Pending live Docker run_ | _Pending_ | _Pending_ | _Pending_ | _Pending_ |

See [docs/RESUME_NOTES.md](docs/RESUME_NOTES.md) for the demo capture checklist and resume bullet templates.
