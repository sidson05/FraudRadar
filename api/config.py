"""Environment configuration for the FraudRadar FastAPI service."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class ApiSettings:
    postgres_host: str = os.getenv("POSTGRES_HOST", "postgres")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "fraud_db")
    postgres_user: str = os.getenv("POSTGRES_USER", "fraud_user")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "fraud_password")
    connect_timeout_sec: int = int(os.getenv("POSTGRES_CONNECT_TIMEOUT", "3"))

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


def get_settings() -> ApiSettings:
    return ApiSettings(
        postgres_host=os.getenv("POSTGRES_HOST", "postgres"),
        postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
        postgres_db=os.getenv("POSTGRES_DB", "fraud_db"),
        postgres_user=os.getenv("POSTGRES_USER", "fraud_user"),
        postgres_password=os.getenv("POSTGRES_PASSWORD", "fraud_password"),
        connect_timeout_sec=int(os.getenv("POSTGRES_CONNECT_TIMEOUT", "3")),
    )
