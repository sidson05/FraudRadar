import os
import psycopg
from fastapi import FastAPI, HTTPException

app = FastAPI(title="Real-Time Fraud Detection API", version="0.1.0")


def get_db_dsn() -> str:
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "fraud_db")
    user = os.getenv("POSTGRES_USER", "fraud_user")
    password = os.getenv("POSTGRES_PASSWORD", "fraud_password")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


@app.get("/health")
def health_check() -> dict[str, str]:
    """Verify API and PostgreSQL connectivity."""
    try:
        with psycopg.connect(get_db_dsn(), connect_timeout=3) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                cur.fetchone()
        return {"status": "ok", "database": "connected"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Database unavailable: {exc}") from exc
