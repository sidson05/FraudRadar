"""Pure metric calculators for precision/recall, latency quantiles, throughput, and batch parity."""

from __future__ import annotations

import math
from collections import Counter


def linear_quantile(sorted_values: list[float], q: float) -> float:
    """Compute quantile q in [0, 1] via linear interpolation on an already-sorted list."""
    if not sorted_values:
        raise ValueError("Cannot compute quantile of empty sequence")
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    pos = q * (len(sorted_values) - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    frac = pos - lo
    return float(sorted_values[lo] + frac * (sorted_values[hi] - sorted_values[lo]))


def compute_classification_metrics(
    ground_truth: dict[str, dict],
    flagged_ids: set[str],
) -> dict:
    """Compare predicted flagged txn_ids against ground-truth records."""
    tp = sum(1 for tid in flagged_ids if ground_truth.get(tid, {}).get("is_fraud", False))
    fp = len(flagged_ids) - tp
    fn = sum(
        1
        for tid, rec in ground_truth.items()
        if rec.get("is_fraud", False) and tid not in flagged_ids
    )
    tn = sum(
        1
        for tid, rec in ground_truth.items()
        if not rec.get("is_fraud", False) and tid not in flagged_ids
    )

    precision = (tp / (tp + fp)) if (tp + fp) > 0 else 0.0
    recall = (tp / (tp + fn)) if (tp + fn) > 0 else 0.0
    f1 = (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

    reason_totals: Counter[str] = Counter()
    reason_hits: Counter[str] = Counter()
    for tid, rec in ground_truth.items():
        reason = rec.get("injected_reason")
        if rec.get("is_fraud") and reason:
            reason_totals[reason] += 1
            if tid in flagged_ids:
                reason_hits[reason] += 1

    recall_by_reason = {
        reason: round(reason_hits[reason] / total, 4)
        for reason, total in sorted(reason_totals.items())
        if total > 0
    }

    return {
        "total_ground_truth": len(ground_truth),
        "ground_truth_fraud": tp + fn,
        "predicted_flagged": len(flagged_ids),
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "recall_by_reason": recall_by_reason,
    }


def compute_latency_percentiles(latencies_ms: list[float]) -> dict:
    """Compute min, p50, p95, p99, max, and mean latency in milliseconds."""
    if not latencies_ms:
        return {
            "count": 0,
            "min_ms": None,
            "mean_ms": None,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
        }

    ordered = sorted(float(v) for v in latencies_ms)
    return {
        "count": len(ordered),
        "min_ms": round(ordered[0], 2),
        "mean_ms": round(sum(ordered) / len(ordered), 2),
        "p50_ms": round(linear_quantile(ordered, 0.50), 2),
        "p95_ms": round(linear_quantile(ordered, 0.95), 2),
        "p99_ms": round(linear_quantile(ordered, 0.99), 2),
        "max_ms": round(ordered[-1], 2),
    }


def summarize_streaming_metrics(progress_records: list[dict]) -> dict:
    """Aggregate Spark StreamingQueryProgress rows, filtering idle 0-row batches for rates."""
    if not progress_records:
        return {
            "total_batches": 0,
            "active_batches": 0,
            "total_input_rows": 0,
            "avg_input_rows_per_sec": None,
            "avg_processed_rows_per_sec": None,
            "max_processed_rows_per_sec": None,
            "avg_batch_duration_ms": None,
            "p95_batch_duration_ms": None,
        }

    active = [r for r in progress_records if int(r.get("num_input_rows", 0)) > 0]
    total_rows = sum(int(r.get("num_input_rows", 0)) for r in active)
    if not active:
        return {
            "total_batches": len(progress_records),
            "active_batches": 0,
            "total_input_rows": 0,
            "avg_input_rows_per_sec": 0.0,
            "avg_processed_rows_per_sec": 0.0,
            "max_processed_rows_per_sec": 0.0,
            "avg_batch_duration_ms": 0.0,
            "p95_batch_duration_ms": 0.0,
        }

    in_rates = [
        float(r["input_rows_per_sec"])
        for r in active
        if r.get("input_rows_per_sec") is not None
    ]
    proc_rates = [
        float(r["processed_rows_per_sec"])
        for r in active
        if r.get("processed_rows_per_sec") is not None
    ]
    durations = sorted(
        float(r["batch_duration_ms"])
        for r in active
        if r.get("batch_duration_ms") is not None
    )

    avg_in = round(sum(in_rates) / len(in_rates), 1) if in_rates else None
    avg_proc = round(sum(proc_rates) / len(proc_rates), 1) if proc_rates else None
    max_proc = round(max(proc_rates), 1) if proc_rates else None
    avg_dur = round(sum(durations) / len(durations), 1) if durations else None
    p95_dur = round(linear_quantile(durations, 0.95), 1) if durations else None

    return {
        "total_batches": len(progress_records),
        "active_batches": len(active),
        "total_input_rows": total_rows,
        "avg_input_rows_per_sec": avg_in,
        "avg_processed_rows_per_sec": avg_proc,
        "max_processed_rows_per_sec": max_proc,
        "avg_batch_duration_ms": avg_dur,
        "p95_batch_duration_ms": p95_dur,
    }


def compute_batch_parity(streaming_ids: set[str], batch_ids: set[str]) -> dict:
    """Measure agreement between real-time streaming flags and static batch flags."""
    overlap = len(streaming_ids & batch_ids)
    union = len(streaming_ids | batch_ids)
    jaccard = (overlap / union) if union > 0 else 1.0
    parity_of_batch = (overlap / len(batch_ids)) if batch_ids else 1.0
    return {
        "streaming_flagged": len(streaming_ids),
        "batch_flagged": len(batch_ids),
        "overlap_count": overlap,
        "jaccard_similarity": round(jaccard, 4),
        "parity_pct_of_batch": round(parity_of_batch * 100.0, 2),
    }
