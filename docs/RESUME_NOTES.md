# Demo Capture Checklist & Resume Bullet Templates

## Demo Capture Checklist (Once Docker Stack Is Running)

1. **Start stack & run full multi-rate benchmarks (1K / 5K / 10K events/sec):**
   ```bash
   make up
   make benchmark-docker
   ```
2. **Capture visuals:**
   - **Benchmark Report (`evaluation/RESULTS.md`):** Copy the live `Sustained Processed/sec`, `p50/p95/p99` latency, and `Precision / Recall` rows into `README.md`.
   - **Spark Streaming UI (`http://localhost:4040`):** Screenshot or GIF of the *Structured Streaming* tab showing `Input Rate` vs. `Process Rate` and `Batch Duration`.
   - **FastAPI Swagger / Output (`http://localhost:8000/docs` and `http://localhost:8000/stats`):** Screenshot or terminal capture of `/stats` and `/flagged?limit=5`.
   - **Smoke check output:** Run `make smoke`.

## Resume Bullet Templates

Replace bracketed placeholders strictly with values observed from your live benchmark run:

- Engineered a real-time fraud detection pipeline (**Apache Kafka KRaft**, **PySpark Structured Streaming**, **PostgreSQL**, **FastAPI**) sustaining **[X,XXX] events/sec** with **p95 end-to-end detection latency of [X.XX]s** across 3 stateful rules (burst, repeated failures, abnormal spend).
- Replaced multi-window SQL aggregations with per-user `applyInPandasWithState` (`RocksDBStateStoreProvider` + 2-min event-time watermark), eliminating duplicate sliding-window alerts and reducing detection delay from **[batch runtime / schedule]** to **[X.XX]s**.
- Implemented idempotent `foreachBatch` PostgreSQL ingestion (`psycopg COPY` + `ON CONFLICT DO NOTHING`) and a FastAPI analytics service with CI-verified unit and end-to-end rule tests.
