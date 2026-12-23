"""Daily batch Spark/Pandas baseline job for latency and rule-parity comparison."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import Counter

import pandas as pd

from spark_jobs.config import RuleConfig
from spark_jobs.rules import UserFraudState
from spark_jobs.stateful_processor import evaluate_user_dataframe


def evaluate_batch_dataframe(
    df: pd.DataFrame,
    rule_cfg: RuleConfig | None = None,
) -> pd.DataFrame:
    """Evaluate all users across a static batch DataFrame using the exact streaming rules."""
    cfg = rule_cfg or RuleConfig()
    if df.empty:
        return pd.DataFrame()

    results: list[pd.DataFrame] = []
    for _, user_pdf in df.groupby("user_id", sort=False):
        out_pdf, _, _ = evaluate_user_dataframe(user_pdf, UserFraudState(), cfg)
        if not out_pdf.empty:
            results.append(out_pdf)

    if not results:
        return pd.DataFrame()
    return pd.concat(results, ignore_index=True)


def _run_python_batch(events_path: str) -> pd.DataFrame:
    with open(events_path, encoding="utf-8") as fh:
        records = [json.loads(line) for line in fh if line.strip()]
    if not records:
        return pd.DataFrame()
    df = pd.DataFrame(records)
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    df["produced_at"] = pd.to_datetime(df["produced_at"], utc=True)
    return evaluate_batch_dataframe(df)


def _run_spark_batch(events_path: str) -> pd.DataFrame:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    from spark_jobs.schemas import EVALUATED_OUTPUT_SCHEMA, KAFKA_EVENT_SCHEMA

    spark = (
        SparkSession.builder.appName("FraudRadar-BatchBaseline")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.executorEnv.PYTHONPATH", "/app")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = (
            spark.read.schema(KAFKA_EVENT_SCHEMA)
            .json(events_path)
            .filter(F.col("txn_id").isNotNull() & F.col("user_id").isNotNull())
            .withColumn("event_time", F.to_timestamp(F.col("event_time")))
            .withColumn("produced_at", F.to_timestamp(F.col("produced_at")))
            .filter(F.col("event_time").isNotNull() & F.col("produced_at").isNotNull())
        )

        def _batch_user_eval(pdf: pd.DataFrame) -> pd.DataFrame:
            out_pdf, _, _ = evaluate_user_dataframe(pdf, UserFraudState(), RuleConfig())
            return out_pdf

        evaluated = raw.groupBy("user_id").applyInPandas(
            _batch_user_eval, schema=EVALUATED_OUTPUT_SCHEMA
        )
        return evaluated.filter(F.col("is_flagged") == True).toPandas()  # noqa: E712
    finally:
        spark.stop()


def run_batch_baseline(
    events_path: str,
    output_path: str,
    flagged_jsonl_path: str | None = None,
    engine: str = "spark",
) -> dict:
    """Run batch fraud evaluation and write summary JSON (plus optional flagged JSONL)."""
    start = time.perf_counter()
    if engine == "python":
        evaluated_df = _run_python_batch(events_path)
        total_events = len(evaluated_df)
        flagged_df = (
            evaluated_df[evaluated_df["is_flagged"]].copy()
            if not evaluated_df.empty
            else pd.DataFrame()
        )
    elif engine == "spark":
        with open(events_path, encoding="utf-8") as fh:
            total_events = sum(1 for line in fh if line.strip())
        flagged_df = _run_spark_batch(events_path)
    else:
        raise ValueError(f"Unsupported engine '{engine}'; expected 'spark' or 'python'")

    elapsed_sec = max(1e-6, time.perf_counter() - start)

    reason_counts: Counter[str] = Counter()
    flagged_records: list[dict] = []
    if not flagged_df.empty:
        for _, row in flagged_df.iterrows():
            reasons_str = str(row["reasons"])
            for reason in reasons_str.split(","):
                if reason.strip():
                    reason_counts[reason.strip()] += 1
            flagged_records.append(
                {
                    "txn_id": str(row["txn_id"]),
                    "user_id": str(row["user_id"]),
                    "amount": float(row["amount"]),
                    "reasons": reasons_str,
                    "event_time": pd.Timestamp(row["event_time"]).isoformat(),
                    "produced_at": pd.Timestamp(row["produced_at"]).isoformat(),
                    "flagged_at": pd.Timestamp(row["flagged_at"]).isoformat()
                    if pd.notna(row["flagged_at"])
                    else None,
                }
            )

    if flagged_jsonl_path:
        parent = os.path.dirname(flagged_jsonl_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(flagged_jsonl_path, "w", encoding="utf-8") as fh:
            for rec in flagged_records:
                fh.write(json.dumps(rec))
                fh.write("\n")

    summary = {
        "engine": engine,
        "events_path": events_path,
        "total_events": total_events,
        "flagged_count": len(flagged_records),
        "wall_clock_sec": round(elapsed_sec, 3),
        "throughput_events_per_sec": round(total_events / elapsed_sec, 1),
        "reason_counts": dict(reason_counts),
        "flagged_txn_ids": [r["txn_id"] for r in flagged_records],
    }

    out_parent = os.path.dirname(output_path)
    if out_parent:
        os.makedirs(out_parent, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)

    return summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="FraudRadar daily batch baseline Spark job")
    parser.add_argument("--events-path", default="/evaluation/events.jsonl")
    parser.add_argument("--output-path", default="/evaluation/batch_results.json")
    parser.add_argument("--flagged-jsonl-path", default=None)
    parser.add_argument("--engine", choices=["spark", "python"], default="spark")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    summary = run_batch_baseline(
        events_path=args.events_path,
        output_path=args.output_path,
        flagged_jsonl_path=args.flagged_jsonl_path,
        engine=args.engine,
    )
    print(
        f"[batch-baseline:{summary['engine']}] total={summary['total_events']:,} "
        f"flagged={summary['flagged_count']:,} wall_clock={summary['wall_clock_sec']}s "
        f"rate={summary['throughput_events_per_sec']:,.1f}/s",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
