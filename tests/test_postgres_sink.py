"""Unit tests for Phase 3 PostgreSQL COPY/upsert sink logic."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

from spark_jobs.postgres_sink import persist_batch_to_postgres, rows_to_flagged_tuples


class _FakeCopy:
    def __init__(self, target: list[tuple]) -> None:
        self._target = target

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def write_row(self, row: tuple) -> None:
        self._target.append(row)


class _FakeCursor:
    def __init__(self) -> None:
        self.executed: list[tuple[str, object]] = []
        self.copied_rows: list[tuple] = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, sql: str, params=None) -> None:
        self.executed.append((sql.strip(), params))

    def copy(self, sql: str):
        self.executed.append((sql.strip(), None))
        return _FakeCopy(self.copied_rows)


class _FakeConnection:
    def __init__(self) -> None:
        self.cursor_obj = _FakeCursor()
        self.committed = False

    def cursor(self):
        return self.cursor_obj

    def commit(self) -> None:
        self.committed = True


def test_persist_batch_with_flagged_rows_uses_copy_and_idempotent_upsert() -> None:
    conn = _FakeConnection()
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    flagged = [("tx1", "user_1", 999.0, "ABNORMAL_AMOUNT", now, now, now)]

    persist_batch_to_postgres(conn, batch_id=7, total_rows=100, flagged_rows=flagged)

    assert conn.committed is True
    assert conn.cursor_obj.copied_rows == flagged
    sql_statements = [sql for sql, _ in conn.cursor_obj.executed]
    assert any("CREATE TEMP TABLE IF NOT EXISTS _flagged_stage" in s for s in sql_statements)
    assert any("COPY _flagged_stage" in s for s in sql_statements)
    assert any("ON CONFLICT (txn_id) DO NOTHING" in s for s in sql_statements)
    assert any("INSERT INTO batch_metrics" in s for s in sql_statements)
    assert conn.cursor_obj.executed[-1][1] == (7, 100, 1)


def test_persist_batch_without_flagged_rows_skips_copy() -> None:
    conn = _FakeConnection()
    persist_batch_to_postgres(conn, batch_id=8, total_rows=50, flagged_rows=[])

    assert conn.committed is True
    assert conn.cursor_obj.copied_rows == []
    assert len(conn.cursor_obj.executed) == 1
    assert conn.cursor_obj.executed[0][1] == (8, 50, 0)


def test_rows_to_flagged_tuples_extracts_ordered_fields() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    row = SimpleNamespace(
        txn_id="t1",
        user_id="u1",
        amount=42.5,
        reasons="BURST",
        event_time=now,
        produced_at=now,
        flagged_at=now,
    )
    assert rows_to_flagged_tuples([row]) == [("t1", "u1", 42.5, "BURST", now, now, now)]
