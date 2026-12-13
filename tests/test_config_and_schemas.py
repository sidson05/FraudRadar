"""Unit tests for configuration parsing, state serialization, and Spark schemas."""

from __future__ import annotations

from api.config import get_settings
from spark_jobs.config import RuleConfig, StreamingConfig, parse_args
from spark_jobs.rules import UserFraudState
from spark_jobs.schemas import EVALUATED_OUTPUT_SCHEMA, KAFKA_EVENT_SCHEMA, STATE_SCHEMA


def test_streaming_config_parse_and_dsn(monkeypatch) -> None:
    monkeypatch.setenv("POSTGRES_HOST", "db.internal")
    monkeypatch.setenv("POSTGRES_PORT", "5433")
    monkeypatch.setenv("POSTGRES_DB", "fraud_test")
    monkeypatch.setenv("POSTGRES_USER", "tester")
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret")

    cfg = parse_args(["--topic", "txns_v2", "--console-only", "--shuffle-partitions", "4"])
    assert cfg.kafka_topic == "txns_v2"
    assert cfg.console_only is True
    assert cfg.shuffle_partitions == 4

    # StreamingConfig defaults are evaluated at class definition time, so verify explicit construction
    explicit = StreamingConfig(
        postgres_host="db.internal",
        postgres_port=5433,
        postgres_db="fraud_test",
        postgres_user="tester",
        postgres_password="secret",
    )
    assert explicit.postgres_dsn == "postgresql://tester:secret@db.internal:5433/fraud_test"

    api_settings = get_settings()
    assert api_settings.postgres_dsn == "postgresql://tester:secret@db.internal:5433/fraud_test"


def test_user_fraud_state_spark_tuple_roundtrip() -> None:
    original = UserFraudState(
        recent_txns=[(1000, 0), (2000, 1)],
        txn_count=5,
        running_avg_amount=123.45,
    )
    packed = original.to_spark_tuple()
    restored = UserFraudState.from_spark_tuple(packed)
    assert restored == original

    empty_restored = UserFraudState.from_spark_tuple(("", 0, 0.0))
    assert empty_restored == UserFraudState()


def test_spark_schemas_have_expected_fields() -> None:
    assert KAFKA_EVENT_SCHEMA.fieldNames() == [
        "txn_id",
        "user_id",
        "amount",
        "payment_status",
        "merchant",
        "city",
        "event_time",
        "produced_at",
    ]
    assert STATE_SCHEMA.fieldNames() == [
        "recent_txns_json",
        "txn_count",
        "running_avg_amount",
    ]
    assert "is_flagged" in EVALUATED_OUTPUT_SCHEMA.fieldNames()
    assert "reasons" in EVALUATED_OUTPUT_SCHEMA.fieldNames()
    assert RuleConfig().burst_threshold == 5
