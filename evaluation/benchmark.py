"""Multi-rate (1K / 5K / 10K events/sec) benchmark orchestrator for Docker or offline dry-run."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
import time

from producer.config import ProducerConfig
from producer.producer import run_producer
from spark_jobs.batch_baseline import run_batch_baseline

from .evaluate import evaluate_run, format_markdown_row
from .loaders import load_streaming_progress


def _reset_docker_state(metrics_log: str) -> None:
    if os.path.exists(metrics_log):
        os.remove(metrics_log)
    subprocess.run(
        [
            "docker",
            "exec",
            "fraud-postgres",
            "psql",
            "-U",
            os.getenv("POSTGRES_USER", "fraud_user"),
            "-d",
            os.getenv("POSTGRES_DB", "fraud_db"),
            "-c",
            "TRUNCATE TABLE flagged_transactions, batch_metrics;",
        ],
        check=True,
    )


def run_dry_run_benchmark(
    rates: list[int],
    duration_sec: float,
    output_md: str,
) -> list[dict]:
    """Run an offline producer + Python batch baseline + evaluator benchmark (no Docker needed)."""
    reports: list[dict] = []
    with tempfile.TemporaryDirectory(prefix="fraudradar_bench_") as tmpdir:
        for rate in rates:
            gt_path = os.path.join(tmpdir, f"gt_{rate}.jsonl")
            events_path = os.path.join(tmpdir, f"events_{rate}.jsonl")
            batch_json = os.path.join(tmpdir, f"batch_{rate}.json")
            flagged_jsonl = os.path.join(tmpdir, f"flagged_{rate}.jsonl")

            prod_summary = run_producer(
                ProducerConfig(
                    rate=rate,
                    duration=duration_sec,
                    num_users=max(10000, rate * 10),
                    ground_truth_path=gt_path,
                    events_out_path=events_path,
                    dry_run=True,
                    seed=42,
                    log_interval=max(5.0, duration_sec + 1.0),
                )
            )
            batch_summary = run_batch_baseline(
                events_path=events_path,
                output_path=batch_json,
                flagged_jsonl_path=flagged_jsonl,
                engine="python",
            )
            report = evaluate_run(
                ground_truth_path=gt_path,
                streaming_metrics_path=None,
                batch_results_path=batch_json,
                flagged_jsonl_path=flagged_jsonl,
                rate_label=f"{rate:,}/s (offline batch)",
            )
            report["producer_avg_rate_per_sec"] = prod_summary["avg_rate_per_sec"]
            report["batch_wall_clock_sec"] = batch_summary["wall_clock_sec"]
            reports.append(report)

    _write_markdown_report(reports, output_md, mode="dry-run")
    return reports


def _wait_for_spark_drain(
    metrics_path: str,
    expected_events: int,
    timeout_sec: float = 180.0,
) -> None:
    """Wait until Spark StreamingMetricsListener records all produced rows (or timeout)."""
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        records = load_streaming_progress(metrics_path)
        processed = sum(int(r.get("num_input_rows", 0)) for r in records)
        if (
            processed >= expected_events
            and records
            and int(records[-1].get("num_input_rows", 0)) == 0
        ):
            return
        time.sleep(2.0)


def run_docker_benchmark(
    rates: list[int],
    duration_sec: float,
    output_md: str,
    drain_wait_sec: float = 180.0,
) -> list[dict]:
    """Execute live Kafka + Spark + Postgres benchmarks at each rate via Docker Compose."""
    reports: list[dict] = []
    os.makedirs("evaluation", exist_ok=True)
    for rate in rates:
        metrics_path = "evaluation/streaming_metrics.jsonl"
        events_path = f"/evaluation/events_{rate}.jsonl"
        gt_path = f"/evaluation/ground_truth_{rate}.jsonl"
        batch_json = f"/evaluation/batch_{rate}.json"
        num_users = max(10_000, int(rate * min(duration_sec, 120.0) * 2.5))

        _reset_docker_state(metrics_path)
        subprocess.run(
            [
                "docker-compose",
                "run",
                "--rm",
                "producer",
                "python",
                "-u",
                "-m",
                "producer.producer",
                "--rate",
                str(rate),
                "--duration",
                str(duration_sec),
                "--num-users",
                str(num_users),
                "--ground-truth-path",
                gt_path,
                "--events-out-path",
                events_path,
            ],
            check=True,
        )
        _wait_for_spark_drain(
            metrics_path,
            expected_events=int(rate * duration_sec * 0.95),
            timeout_sec=drain_wait_sec,
        )
        subprocess.run(
            [
                "docker",
                "exec",
                "fraud-spark",
                "/opt/spark/bin/spark-submit",
                "--master",
                "local[*]",
                "/app/spark_jobs/batch_baseline.py",
                "--events-path",
                events_path,
                "--output-path",
                batch_json,
                "--engine",
                "spark",
            ],
            check=True,
        )
        report = evaluate_run(
            ground_truth_path=f"evaluation/ground_truth_{rate}.jsonl",
            streaming_metrics_path=metrics_path,
            batch_results_path=f"evaluation/batch_{rate}.json",
            rate_label=f"{rate:,}/s",
        )
        reports.append(report)

    _write_markdown_report(reports, output_md, mode="docker")
    return reports


def _write_markdown_report(reports: list[dict], output_md: str, mode: str) -> None:
    parent = os.path.dirname(output_md)
    if parent:
        os.makedirs(parent, exist_ok=True)

    lines = [
        f"# FraudRadar Benchmark Results ({mode} mode)",
        "",
        (
            "| Target Rate | Sustained Processed/sec | p50 Latency | "
            "p95 Latency | p99 Latency | Precision / Recall |"
        ),
        "|---:|---:|---:|---:|---:|---:|",
    ]
    for rep in reports:
        lines.append(format_markdown_row(rep))
    lines.append("")

    with open(output_md, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run FraudRadar multi-rate benchmarks")
    parser.add_argument("--rates", type=int, nargs="+", default=[1000, 5000, 10000])
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--mode", choices=["docker", "dry-run"], default="docker")
    parser.add_argument("--output-md", default="evaluation/RESULTS.md")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.mode == "dry-run":
        reports = run_dry_run_benchmark(args.rates, args.duration, args.output_md)
    else:
        reports = run_docker_benchmark(args.rates, args.duration, args.output_md)

    for rep in reports:
        print(format_markdown_row(rep))
    return 0


if __name__ == "__main__":
    sys.exit(main())
