"""Spark StreamingQueryListener that records throughput and latency metrics to JSONL."""

from __future__ import annotations

import json
import os

from pyspark.sql.streaming import StreamingQueryListener


class StreamingMetricsListener(StreamingQueryListener):
    """Logs StreamingQueryProgress throughput/latency fields for Phase 5 evaluation."""

    def __init__(self, log_path: str) -> None:
        self.log_path = log_path
        parent = os.path.dirname(log_path)
        if parent:
            os.makedirs(parent, exist_ok=True)

    def onQueryStarted(self, event) -> None:
        pass

    def onQueryProgress(self, event) -> None:
        p = event.progress
        record = {
            "batch_id": p.batchId,
            "timestamp": p.timestamp,
            "num_input_rows": p.numInputRows,
            "input_rows_per_sec": p.inputRowsPerSecond,
            "processed_rows_per_sec": p.processedRowsPerSecond,
            "batch_duration_ms": p.batchDuration,
            "state_operators": [
                {
                    "num_rows_total": op.numRowsTotal,
                    "num_rows_updated": op.numRowsUpdated,
                    "num_rows_removed": op.numRowsDroppedByWatermark,
                }
                for op in p.stateOperators
            ],
        }
        with open(self.log_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(record))
            fh.write("\n")

    def onQueryTerminated(self, event) -> None:
        pass
