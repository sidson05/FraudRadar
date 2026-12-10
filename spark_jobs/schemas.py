"""Explicit PySpark schemas for Kafka input events, per-user state, and evaluated output."""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

KAFKA_EVENT_SCHEMA = StructType(
    [
        StructField("txn_id", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("amount", DoubleType(), nullable=False),
        StructField("payment_status", StringType(), nullable=False),
        StructField("merchant", StringType(), nullable=False),
        StructField("city", StringType(), nullable=False),
        StructField("event_time", StringType(), nullable=False),
        StructField("produced_at", StringType(), nullable=False),
    ]
)

STATE_SCHEMA = StructType(
    [
        StructField("recent_txns_json", StringType(), nullable=False),
        StructField("txn_count", LongType(), nullable=False),
        StructField("running_avg_amount", DoubleType(), nullable=False),
    ]
)

EVALUATED_OUTPUT_SCHEMA = StructType(
    [
        StructField("txn_id", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("amount", DoubleType(), nullable=False),
        StructField("payment_status", StringType(), nullable=False),
        StructField("merchant", StringType(), nullable=False),
        StructField("city", StringType(), nullable=False),
        StructField("event_time", TimestampType(), nullable=False),
        StructField("produced_at", TimestampType(), nullable=False),
        StructField("is_flagged", BooleanType(), nullable=False),
        StructField("reasons", StringType(), nullable=False),
        StructField("flagged_at", TimestampType(), nullable=True),
    ]
)
