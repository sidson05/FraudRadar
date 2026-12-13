"""Unit tests for the live API smoke_check script."""

from __future__ import annotations

import json
import urllib.error

import pytest

from scripts import smoke_check


def test_run_smoke_check_success(monkeypatch) -> None:
    responses = {
        "http://localhost:8000/health": {"status": "ok", "database": "connected"},
        "http://localhost:8000/stats": {"total_processed": 500, "total_flagged": 12},
        "http://localhost:8000/flagged?limit=5": {"count": 5, "items": []},
    }

    monkeypatch.setattr(smoke_check, "fetch_json", lambda url, timeout=5.0: responses[url])
    report = smoke_check.run_smoke_check("http://localhost:8000/")
    assert report["health"]["status"] == "ok"
    assert report["sample_flagged_count"] == 5


def test_run_smoke_check_fails_on_unhealthy_status(monkeypatch) -> None:
    monkeypatch.setattr(
        smoke_check,
        "fetch_json",
        lambda _url, timeout=5.0: {"status": "degraded"},
    )
    with pytest.raises(RuntimeError, match="Unexpected /health payload"):
        smoke_check.run_smoke_check("http://localhost:8000")


def test_smoke_check_cli_returns_nonzero_on_connection_error(monkeypatch, capsys) -> None:
    def _raise(_url, timeout=5.0):
        raise urllib.error.URLError("connection refused")

    monkeypatch.setattr(smoke_check, "fetch_json", _raise)
    exit_code = smoke_check.main(["--base-url", "http://localhost:8000"])
    assert exit_code == 1
    captured = capsys.readouterr()
    assert "FAILED" in captured.err

    # Also test main() success path prints valid JSON
    monkeypatch.setattr(
        smoke_check,
        "run_smoke_check",
        lambda _base, timeout=5.0: {"health": {"status": "ok"}},
    )
    assert smoke_check.main([]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["health"]["status"] == "ok"
