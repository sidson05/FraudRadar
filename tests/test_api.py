"""Unit tests for Phase 4 FastAPI endpoints and repository queries."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient

from api.db import get_db_connection
from api.main import create_app


class _FakeCursor:
    def __init__(self, handler) -> None:
        self._handler = handler
        self._result = []
        self.queries: list[tuple[str, object]] = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, sql: str, params=None) -> None:
        self.queries.append((sql, params))
        self._result = self._handler(sql, params)

    def fetchone(self):
        return self._result[0] if self._result else None

    def fetchall(self):
        return self._result


class _FakeConn:
    def __init__(self, handler) -> None:
        self.cursor_obj = _FakeCursor(handler)

    def cursor(self):
        return self.cursor_obj


def _make_client(handler) -> TestClient:
    app = create_app()
    fake_conn = _FakeConn(handler)

    def _override_conn():
        yield fake_conn

    app.dependency_overrides[get_db_connection] = _override_conn
    return TestClient(app)


def test_health_ok_and_db_failure() -> None:
    ok_client = _make_client(lambda _sql, _p: [(1,)])
    res = ok_client.get("/health")
    assert res.status_code == 200
    assert res.json() == {"status": "ok", "database": "connected"}

    def _fail(_sql, _p):
        raise RuntimeError("connection refused")

    err_client = _make_client(_fail)
    res_err = err_client.get("/health")
    assert res_err.status_code == 503


def test_list_flagged_returns_items_with_latency_and_filters() -> None:
    t_event = datetime(2026, 12, 12, 10, 0, 0, tzinfo=UTC)
    t_prod = t_event + timedelta(milliseconds=250)
    t_flag = t_prod + timedelta(milliseconds=1450)
    sample_row = ("tx_100", "user_00010", 1250.5, "BURST,ABNORMAL_AMOUNT", t_event, t_prod, t_flag)

    captured: list[tuple[str, object]] = []

    def _handler(sql: str, params):
        captured.append((sql, params))
        return [sample_row]

    client = _make_client(_handler)
    res = client.get("/flagged?limit=25&offset=5&user_id=user_00010&reason=BURST")
    assert res.status_code == 200
    body = res.json()
    assert body["count"] == 1
    assert body["limit"] == 25
    assert body["offset"] == 5
    item = body["items"][0]
    assert item["txn_id"] == "tx_100"
    assert item["reason_list"] == ["BURST", "ABNORMAL_AMOUNT"]
    assert item["detection_latency_ms"] == 1450.0

    sql_executed, params_executed = captured[0]
    assert "user_id = %s" in sql_executed
    assert "string_to_array(reasons, ',')" in sql_executed
    assert params_executed == ("user_00010", "BURST", 25, 5)


def test_list_flagged_validates_limit_bounds() -> None:
    client = _make_client(lambda _s, _p: [])
    assert client.get("/flagged?limit=0").status_code == 422
    assert client.get("/flagged?limit=501").status_code == 422


def test_get_flagged_by_id_found_and_404() -> None:
    t0 = datetime(2026, 12, 12, 10, 0, 0, tzinfo=UTC)
    row = (
        "tx_42",
        "user_00042",
        55.0,
        "REPEATED_FAILED_PAYMENTS",
        t0,
        t0,
        t0 + timedelta(seconds=2),
    )

    found_client = _make_client(lambda _s, p: [row] if p == ("tx_42",) else [])
    ok = found_client.get("/flagged/tx_42")
    assert ok.status_code == 200
    assert ok.json()["txn_id"] == "tx_42"
    assert ok.json()["detection_latency_ms"] == 2000.0

    missing = found_client.get("/flagged/tx_missing")
    assert missing.status_code == 404


def test_stats_returns_counts_per_reason_and_fraud_rate() -> None:
    def _handler(sql: str, _params):
        if "FROM batch_metrics" in sql:
            return [(10000, 12, 250, 1120.456, 2450.789)]
        return [("BURST", 140), ("REPEATED_FAILED_PAYMENTS", 80), ("ABNORMAL_AMOUNT", 50)]

    client = _make_client(_handler)
    res = client.get("/stats")
    assert res.status_code == 200
    assert res.json() == {
        "total_processed": 10000,
        "total_flagged": 250,
        "fraud_rate_pct": 2.5,
        "batches_processed": 12,
        "counts_per_reason": {
            "BURST": 140,
            "REPEATED_FAILED_PAYMENTS": 80,
            "ABNORMAL_AMOUNT": 50,
        },
        "avg_latency_ms": 1120.46,
        "p95_latency_ms": 2450.79,
    }


def test_stats_handles_empty_database() -> None:
    def _handler(sql: str, _params):
        if "FROM batch_metrics" in sql:
            return [(0, 0, 0, None, None)]
        return []

    client = _make_client(_handler)
    res = client.get("/stats")
    assert res.status_code == 200
    assert res.json() == {
        "total_processed": 0,
        "total_flagged": 0,
        "fraud_rate_pct": 0.0,
        "batches_processed": 0,
        "counts_per_reason": {},
        "avg_latency_ms": None,
        "p95_latency_ms": None,
    }
