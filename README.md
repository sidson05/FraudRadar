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
