"""FastAPI route definitions for FraudRadar."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query

from .db import get_db_connection
from .repository import (
    check_db_health,
    get_flagged_transaction,
    get_fraud_stats,
    list_flagged_transactions,
)
from .schemas import (
    FlaggedListResponse,
    FlaggedTransaction,
    HealthResponse,
    StatsResponse,
)

router = APIRouter()
DbConn = Annotated[Any, Depends(get_db_connection)]


@router.get("/health", response_model=HealthResponse, tags=["system"])
def health_check(conn: DbConn) -> HealthResponse:
    """Verify API and PostgreSQL connectivity."""
    try:
        check_db_health(conn)
        return HealthResponse(status="ok", database="connected")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Database unavailable: {exc}") from exc


@router.get("/flagged", response_model=FlaggedListResponse, tags=["fraud"])
def list_flagged(
    conn: DbConn,
    limit: int = Query(default=50, ge=1, le=500, description="Max rows to return"),
    offset: int = Query(default=0, ge=0, description="Pagination offset"),
    user_id: str | None = Query(default=None, description="Optional exact user_id filter"),
    reason: str | None = Query(default=None, description="Optional exact rule reason filter"),
) -> FlaggedListResponse:
    """Return latest flagged transactions ordered by flagged_at DESC."""
    items = list_flagged_transactions(
        conn, limit=limit, offset=offset, user_id=user_id, reason=reason
    )
    return FlaggedListResponse(count=len(items), limit=limit, offset=offset, items=items)


@router.get("/flagged/{txn_id}", response_model=FlaggedTransaction, tags=["fraud"])
def get_flagged_by_id(
    txn_id: str,
    conn: DbConn,
) -> FlaggedTransaction:
    """Lookup a single flagged transaction by txn_id."""
    record = get_flagged_transaction(conn, txn_id)
    if record is None:
        raise HTTPException(status_code=404, detail=f"Flagged transaction '{txn_id}' not found")
    return record


@router.get("/stats", response_model=StatsResponse, tags=["fraud"])
def get_stats(conn: DbConn) -> StatsResponse:
    """Return per-reason fraud counts, total processed volume, fraud rate, and latencies."""
    return get_fraud_stats(conn)
