"""Pydantic response schemas for FraudRadar API endpoints."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class HealthResponse(BaseModel):
    status: str
    database: str


class FlaggedTransaction(BaseModel):
    txn_id: str
    user_id: str
    amount: float
    reasons: str
    reason_list: list[str] = Field(default_factory=list)
    event_time: datetime
    produced_at: datetime
    flagged_at: datetime
    detection_latency_ms: float | None = None


class FlaggedListResponse(BaseModel):
    count: int
    limit: int
    offset: int
    items: list[FlaggedTransaction]


class StatsResponse(BaseModel):
    total_processed: int
    total_flagged: int
    fraud_rate_pct: float
    batches_processed: int
    counts_per_reason: dict[str, int]
    avg_latency_ms: float | None = None
    p95_latency_ms: float | None = None
