"""Unit tests for Phase 5 evaluation metrics, loaders, evaluate CLI, and dry-run benchmark."""

from __future__ import annotations

import builtins
import json
import sys
from types import SimpleNamespace

from evaluation.benchmark import run_dry_run_benchmark
from evaluation.evaluate import format_markdown_row
from evaluation.evaluate import main as eval_main
from evaluation.loaders import load_flagged_from_postgres
from evaluation.metrics import (
    compute_batch_parity,
    compute_classification_metrics,
    compute_latency_percentiles,
    summarize_streaming_metrics,
)


def test_compute_classification_metrics_and_per_reason_recall() -> None:
    gt = {
        "t1": {"is_fraud": True, "injected_reason": "BURST"},
        "t2": {"is_fraud": True, "injected_reason": "BURST"},
        "t3": {"is_fraud": True, "injected_reason": "ABNORMAL_AMOUNT"},
        "t4": {"is_fraud": False, "injected_reason": None},
        "t5": {"is_fraud": False, "injected_reason": None},
    }
    flagged = {"t1", "t3", "t4"}  # TP=2, FP=1, FN=1, TN=1

    metrics = compute_classification_metrics(gt, flagged)
    assert metrics["tp"] == 2
    assert metrics["fp"] == 1
    assert metrics["fn"] == 1
    assert metrics["tn"] == 1
    assert metrics["precision"] == round(2 / 3, 4)
    assert metrics["recall"] == round(2 / 3, 4)
    assert metrics["recall_by_reason"] == {"ABNORMAL_AMOUNT": 1.0, "BURST": 0.5}


def test_compute_latency_percentiles_and_empty() -> None:
    empty = compute_latency_percentiles([])
    assert empty["count"] == 0
    assert empty["p95_ms"] is None

    lat = compute_latency_percentiles([100.0, 200.0, 300.0, 400.0, 500.0])
    assert lat["count"] == 5
    assert lat["min_ms"] == 100.0
    assert lat["p50_ms"] == 300.0
    assert lat["p95_ms"] == 480.0
    assert lat["max_ms"] == 500.0


def test_summarize_streaming_metrics_ignores_idle_batches() -> None:
    progress = [
        {
            "batch_id": 0,
            "num_input_rows": 0,
            "input_rows_per_sec": 0.0,
            "processed_rows_per_sec": 0.0,
            "batch_duration_ms": 50,
        },
        {
            "batch_id": 1,
            "num_input_rows": 2000,
            "input_rows_per_sec": 1000.0,
            "processed_rows_per_sec": 2500.0,
            "batch_duration_ms": 800,
        },
        {
            "batch_id": 2,
            "num_input_rows": 3000,
            "input_rows_per_sec": 1500.0,
            "processed_rows_per_sec": 3500.0,
            "batch_duration_ms": 1000,
        },
    ]
    summary = summarize_streaming_metrics(progress)
    assert summary["total_batches"] == 3
    assert summary["active_batches"] == 2
    assert summary["total_input_rows"] == 5000
    assert summary["avg_input_rows_per_sec"] == 1250.0
    assert summary["avg_processed_rows_per_sec"] == 3000.0
    assert summary["max_processed_rows_per_sec"] == 3500.0


def test_compute_batch_parity() -> None:
    parity = compute_batch_parity({"a", "b", "c"}, {"b", "c", "d"})
    assert parity["overlap_count"] == 2
    assert parity["jaccard_similarity"] == 0.5
    assert parity["parity_pct_of_batch"] == round((2 / 3) * 100.0, 2)


def test_evaluate_run_and_cli_with_offline_jsonl(tmp_path) -> None:
    gt_file = tmp_path / "gt.jsonl"
    flagged_file = tmp_path / "flagged.jsonl"
    metrics_file = tmp_path / "stream.jsonl"
    batch_file = tmp_path / "batch.json"
    out_json = tmp_path / "eval_out.json"

    gt_file.write_text(
        "\n".join(
            [
                json.dumps({"txn_id": "t1", "is_fraud": True, "injected_reason": "BURST"}),
                json.dumps({"txn_id": "t2", "is_fraud": False, "injected_reason": None}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    flagged_file.write_text(
        json.dumps(
            {
                "txn_id": "t1",
                "produced_at": "2026-12-19T10:00:00Z",
                "flagged_at": "2026-12-19T10:00:01.500Z",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    metrics_file.write_text(
        json.dumps(
            {
                "batch_id": 1,
                "num_input_rows": 2000,
                "input_rows_per_sec": 1000.0,
                "processed_rows_per_sec": 1200.0,
                "batch_duration_ms": 900,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    batch_file.write_text(
        json.dumps(
            {
                "wall_clock_sec": 0.8,
                "throughput_events_per_sec": 2500.0,
                "flagged_txn_ids": ["t1"],
            }
        ),
        encoding="utf-8",
    )

    assert (
        eval_main(
            [
                "--ground-truth",
                str(gt_file),
                "--streaming-metrics",
                str(metrics_file),
                "--batch-results",
                str(batch_file),
                "--flagged-jsonl",
                str(flagged_file),
                "--rate-label",
                "1,000/s",
                "--output-json",
                str(out_json),
            ]
        )
        == 0
    )

    report = json.loads(out_json.read_text(encoding="utf-8"))
    assert report["classification"]["precision"] == 1.0
    assert report["classification"]["recall"] == 1.0
    assert report["latency_ms"]["p50_ms"] == 1500.0
    assert report["batch_comparison"]["parity"]["parity_pct_of_batch"] == 100.0
    assert "| 1,000/s | 1,200.0/s | 1500.0 ms |" in format_markdown_row(report)


def test_dry_run_benchmark_generates_markdown_report(tmp_path) -> None:
    md_out = tmp_path / "RESULTS.md"
    reports = run_dry_run_benchmark(rates=[1000], duration_sec=0.5, output_md=str(md_out))
    assert len(reports) == 1
    assert md_out.exists()
    content = md_out.read_text(encoding="utf-8")
    assert "FraudRadar Benchmark Results (dry-run mode)" in content
    assert "1,000/s (offline batch)" in content


def test_load_flagged_from_postgres_falls_back_to_docker_psql(monkeypatch) -> None:
    real_import = builtins.__import__

    def _no_psycopg(name, *args, **kwargs):
        if name == "psycopg":
            raise ModuleNotFoundError("No module named 'psycopg'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _no_psycopg)
    monkeypatch.delitem(sys.modules, "psycopg", raising=False)
    monkeypatch.setattr(
        "evaluation.loaders.subprocess.run",
        lambda *_a, **_kw: SimpleNamespace(stdout="tx_1,125.5\ntx_2,340.0\n"),
    )

    ids, latencies = load_flagged_from_postgres("postgresql://fraud_user:pw@localhost:5432/fraud_db")
    assert ids == {"tx_1", "tx_2"}
    assert latencies == [125.5, 340.0]
