"""FastAPI application entrypoint for FraudRadar."""

from __future__ import annotations

from fastapi import FastAPI

from .routes import router


def create_app() -> FastAPI:
    application = FastAPI(
        title="FraudRadar — Real-Time Fraud Detection API",
        version="0.2.0",
        description="Query flagged transactions, rule counts, and detection latency metrics.",
    )
    application.include_router(router)
    return application


app = create_app()
