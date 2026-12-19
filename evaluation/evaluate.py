"""CLI evaluation script computing throughput, latency, precision/recall, and batch parity."""

from __future__ import annotations

import argparse
import json
import os
import sys

from .loaders import (
    load_batch_results,
    load_flagged_from_jsonl,
    load_flagged_from_postgres,
    load_ground_truth,
    load_streaming_progress,
)
from .metrics import (
    compute_batch_parity,
    compute_classification_metrics,
    compute_latency_percentiles,
    summarize_streaming_metrics,
)


def default_postgres_dsn() -> str:
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "fraud_db")
    user = os.getenv("POSTGRES_USER", "fraud_user")
    password = os.getenv("POSTGRES_PASSWORD", "fraud_password")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def evaluate_run(
    ground_truth_path: str,
    streaming_metrics_path: str | None = None,
    batch_results_path: str | None = None,
    flagged_jsonl_path: str | None = None,
    postgres_dsn: str | None = None,
    rate_label: str = "custom",
) -> dict:
    """Evaluate one pipeline run and return a structured report."""
    ground_truth = load_ground_truth(ground_truth_path)

    if flagged_jsonl_path:
        flagged_ids, latencies_ms = load_flagged_from_jsonl(flagged_jsonl_path)
        source = "jsonl"
    else:
        dsn = postgres_dsn or default_postgres_dsn()
        flagged_ids, latencies_ms = load_flagged_from_postgres(dsn)
        source = "postgres"

    classification = compute_classification_metrics(ground_truth, flagged_ids)
    latency = compute_latency_percentiles(latencies_ms)
    progress = (
        load_streaming_progress(streaming_metrics_path)
        if streaming_metrics_path
        else []
    )
    throughput = summarize_streaming_metrics(progress)

    batch_summary = load_batch_results(batch_results_path) if batch_results_path else None
    batch_comparison = None
    if batch_summary is not None:
        batch_ids = set(batch_summary.get("flagged_txn_ids", []))
        parity = compute_batch_parity(flagged_ids, batch_ids)
        batch_comparison = {
            "batch_wall_clock_sec": batch_summary.get("wall_clock_sec"),
            "batch_throughput_events_per_sec": batch_summary.get("throughput_events_per_sec"),
            "parity": parity,
        }

    return {
        "rate_label": rate_label,
        "flagged_source": source,
        "classification": classification,
        "latency_ms": latency,
        "streaming_throughput": throughput,
        "batch_comparison": batch_comparison,
    }


def format_markdown_row(report: dict) -> str:
    """Format an evaluation report as a single Markdown table row."""
    tp = report["streaming_throughput"]
    lat = report["latency_ms"]
    cls = report["classification"]

    proc_rate = (
        f"{tp['avg_processed_rows_per_sec']:,.1f}/s"
        if tp["avg_processed_rows_per_sec"]
        else "N/A"
    )
    p50 = f"{lat['p50_ms']:.1f} ms" if lat["p50_ms"] is not None else "N/A"
    p95 = f"{lat['p95_ms']:.1f} ms" if lat["p95_ms"] is not None else "N/A"
    p99 = f"{lat['p99_ms']:.1f} ms" if lat["p99_ms"] is not None else "N/A"
    pr = f"{cls['precision'] * 100:.2f}% / {cls['recall'] * 100:.2f}%"
    return f"| {report['rate_label']} | {proc_rate} | {p50} | {p95} | {p99} | {pr} |"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Evaluate FraudRadar detection quality and latency"
    )
    parser.add_argument("--ground-truth", default="evaluation/ground_truth.jsonl")
    parser.add_argument("--streaming-metrics", default="evaluation/streaming_metrics.jsonl")
    parser.add_argument("--batch-results", default="evaluation/batch_results.json")
    parser.add_argument(
        "--flagged-jsonl",
        default=None,
        help="Offline flagged JSONL instead of Postgres",
    )
    parser.add_argument("--postgres-dsn", default=None)
    parser.add_argument("--rate-label", default="1,000/s")
    parser.add_argument("--output-json", default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = evaluate_run(
        ground_truth_path=args.ground_truth,
        streaming_metrics_path=args.streaming_metrics,
        batch_results_path=args.batch_results,
        flagged_jsonl_path=args.flagged_jsonl,
        postgres_dsn=args.postgres_dsn,
        rate_label=args.rate_label,
    )
    if args.output_json:
        parent = os.path.dirname(args.output_json)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(args.output_json, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)

    print(json.dumps(report, indent=2))
    print("\nMarkdown Summary Row:")
    print(
        "| Target Rate | Sustained Processed/sec | p50 Latency | "
        "p95 Latency | p99 Latency | Precision / Recall |"
    )
    print("|---:|---:|---:|---:|---:|---:|")
    print(format_markdown_row(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
