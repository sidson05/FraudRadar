"""Database connection dependency for FastAPI routes."""

from __future__ import annotations

from collections.abc import Generator

from .config import get_settings


def get_db_connection() -> Generator:
    """Yield a psycopg connection configured from environment settings."""
    import psycopg

    settings = get_settings()
    with psycopg.connect(
        settings.postgres_dsn, connect_timeout=settings.connect_timeout_sec
    ) as conn:
        yield conn
