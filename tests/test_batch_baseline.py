"""Unit tests for Phase 5 batch baseline fraud detection job."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from spark_jobs.batch_baseline import main, run_batch_baseline


def _write_sample_events(path) -> list[dict]:
    t0 = datetime(2026, 12, 19, 10, 0, 0, tzinfo=timezone.utc)
    events = []
    # 5 rapid events for user_burst -> 5th triggers BURST
    for idx in range(5):
        ts = (t0 + timedelta(seconds=idx * 10)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        events.append(
            {
                "txn_id": f"b_{idx}",
                "user_id": "user_burst",
                "amount": 25.0,
                "payment_status": "SUCCESS",
                "merchant": "M1",
                "city": "Mumbai",
                "event_time": ts,
                "produced_at": ts,
            }
        )
    # 1 clean event for another user
    ts_clean = t0.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    events.append(
        {
            "txn_id": "c_0",
            "user_id": "user_clean",
            "amount": 40.0,
            "payment_status": "SUCCESS",
            "merchant": "M2",
            "city": "Delhi",
            "event_time": ts_clean,
            "produced_at": ts_clean,
        }
    )
    path.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")
    return events


def test_run_batch_baseline_python_engine_flags_fraud_and_writes_outputs(tmp_path) -> None:
    events_file = tmp_path / "events.jsonl"
    out_json = tmp_path / "batch_results.json"
    flagged_jsonl = tmp_path / "batch_flagged.jsonl"
    _write_sample_events(events_file)

    summary = run_batch_baseline(
        events_path=str(events_file),
        output_path=str(out_json),
        flagged_jsonl_path=str(flagged_jsonl),
        engine="python",
    )

    assert summary["engine"] == "python"
    assert summary["total_events"] == 6
    assert summary["flagged_count"] == 1
    assert summary["flagged_txn_ids"] == ["b_4"]
    assert summary["reason_counts"] == {"BURST": 1}

    persisted = json.loads(out_json.read_text(encoding="utf-8"))
    assert persisted["flagged_txn_ids"] == ["b_4"]
    flagged_lines = flagged_jsonl.read_text(encoding="utf-8").strip().splitlines()
    assert len(flagged_lines) == 1
    assert json.loads(flagged_lines[0])["reasons"] == "BURST"


def test_batch_baseline_cli_and_invalid_engine(tmp_path) -> None:
    events_file = tmp_path / "events.jsonl"
    out_json = tmp_path / "out.json"
    _write_sample_events(events_file)

    assert (
        main(
            [
                "--events-path",
                str(events_file),
                "--output-path",
                str(out_json),
                "--engine",
                "python",
            ]
        )
        == 0
    )

    with pytest.raises(ValueError, match="Unsupported engine"):
        run_batch_baseline(str(events_file), str(out_json), engine="invalid")
