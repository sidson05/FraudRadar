"""Configuration and rule thresholds for Spark Structured Streaming fraud detection."""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class RuleConfig:
    window_ms: int = 120_000
    burst_threshold: int = 5
    failed_threshold: int = 3
    abnormal_multiplier: float = 10.0
    min_history_for_avg: int = 3
    state_timeout_ms: int = 300_000


@dataclass(frozen=True)
class StreamingConfig:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "transactions")
    starting_offsets: str = os.getenv("SPARK_STARTING_OFFSETS", "latest")
    watermark_delay: str = os.getenv("WATERMARK_DELAY", "2 minutes")
    trigger_interval: str = os.getenv("SPARK_TRIGGER_INTERVAL", "2 seconds")
    shuffle_partitions: int = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "6"))
    checkpoint_dir: str = os.getenv("SPARK_CHECKPOINT_DIR", "/opt/spark-data/checkpoints")
    clean_parquet_dir: str = os.getenv(
        "CLEAN_TXNS_PARQUET_DIR", "/opt/spark-data/clean_transactions"
    )
    metrics_log_path: str = os.getenv(
        "STREAMING_METRICS_LOG", "/evaluation/streaming_metrics.jsonl"
    )
    postgres_host: str = os.getenv("POSTGRES_HOST", "postgres")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "fraud_db")
    postgres_user: str = os.getenv("POSTGRES_USER", "fraud_user")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "fraud_password")
    console_only: bool = False

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


def parse_args(argv: list[str] | None = None) -> StreamingConfig:
    parser = argparse.ArgumentParser(description="FraudRadar Spark Structured Streaming job")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    )
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "transactions"))
    parser.add_argument(
        "--starting-offsets",
        default=os.getenv("SPARK_STARTING_OFFSETS", "latest"),
    )
    parser.add_argument(
        "--watermark-delay",
        default=os.getenv("WATERMARK_DELAY", "2 minutes"),
    )
    parser.add_argument(
        "--trigger-interval",
        default=os.getenv("SPARK_TRIGGER_INTERVAL", "2 seconds"),
    )
    parser.add_argument(
        "--shuffle-partitions",
        type=int,
        default=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "6")),
    )
    parser.add_argument(
        "--checkpoint-dir",
        default=os.getenv("SPARK_CHECKPOINT_DIR", "/opt/spark-data/checkpoints"),
    )
    parser.add_argument(
        "--clean-parquet-dir",
        default=os.getenv("CLEAN_TXNS_PARQUET_DIR", "/opt/spark-data/clean_transactions"),
    )
    parser.add_argument(
        "--metrics-log-path",
        default=os.getenv("STREAMING_METRICS_LOG", "/evaluation/streaming_metrics.jsonl"),
    )
    parser.add_argument(
        "--console-only",
        action="store_true",
        help="Write evaluated rows to console instead of Postgres/Parquet (useful for smoke tests)",
    )
    args = parser.parse_args(argv)
    return StreamingConfig(
        kafka_bootstrap_servers=args.bootstrap_servers,
        kafka_topic=args.topic,
        starting_offsets=args.starting_offsets,
        watermark_delay=args.watermark_delay,
        trigger_interval=args.trigger_interval,
        shuffle_partitions=args.shuffle_partitions,
        checkpoint_dir=args.checkpoint_dir,
        clean_parquet_dir=args.clean_parquet_dir,
        metrics_log_path=args.metrics_log_path,
        console_only=args.console_only,
    )
