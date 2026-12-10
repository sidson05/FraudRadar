"""Configuration and CLI argument parsing for the transaction event producer."""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class ProducerConfig:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic: str = os.getenv("KAFKA_TOPIC", "transactions")
    rate: int = 1000
    duration: float | None = None
    total_events: int | None = None
    fraud_rate: float = 0.025
    noise_rate: float = 0.005
    jitter_rate: float = 0.05
    num_users: int = 3000
    num_merchants: int = 200
    num_cities: int = 50
    ground_truth_path: str = os.getenv("GROUND_TRUTH_PATH", "/evaluation/ground_truth.jsonl")
    events_out_path: str | None = None
    dry_run: bool = False
    seed: int = 42
    log_interval: float = 5.0

    def validate(self) -> None:
        if self.rate < 0:
            raise ValueError("rate must be >= 0 (0 means unthrottled)")
        if self.duration is not None and self.duration <= 0:
            raise ValueError("duration must be > 0")
        if self.total_events is not None and self.total_events <= 0:
            raise ValueError("total_events must be > 0")
        if not 0.0 <= self.fraud_rate <= 1.0:
            raise ValueError("fraud_rate must be between 0.0 and 1.0")
        if not 0.0 <= self.noise_rate <= 1.0:
            raise ValueError("noise_rate must be between 0.0 and 1.0")
        if not 0.0 <= self.jitter_rate <= 1.0:
            raise ValueError("jitter_rate must be between 0.0 and 1.0")
        if self.fraud_rate + self.noise_rate > 1.0:
            raise ValueError("fraud_rate + noise_rate must be <= 1.0")
        if self.num_users < 10:
            raise ValueError("num_users must be >= 10")
        if self.num_merchants < 1 or self.num_cities < 1:
            raise ValueError("num_merchants and num_cities must be >= 1")


def parse_args(argv: list[str] | None = None) -> ProducerConfig:
    parser = argparse.ArgumentParser(
        description="FraudRadar high-throughput transaction event producer"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        help="Kafka bootstrap servers (default: env KAFKA_BOOTSTRAP_SERVERS or kafka:9092)",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "transactions"),
        help="Target Kafka topic (default: transactions)",
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=1000,
        help="Target events/sec (e.g. 1000, 5000, 10000; 0 = unthrottled)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Run duration in seconds (optional; omit to run until Ctrl+C or --total-events)",
    )
    parser.add_argument(
        "--total-events",
        type=int,
        default=None,
        help="Stop after emitting N events (optional)",
    )
    parser.add_argument(
        "--fraud-rate",
        type=float,
        default=0.025,
        help="Target fraction of fraudulent events (default: 0.025 = 2.5%%)",
    )
    parser.add_argument(
        "--noise-rate",
        type=float,
        default=0.005,
        help="Target fraction of borderline non-fraud noise events (default: 0.005)",
    )
    parser.add_argument(
        "--jitter-rate",
        type=float,
        default=0.05,
        help="Fraction of normal events with 30s-180s out-of-order event_time jitter",
    )
    parser.add_argument("--num-users", type=int, default=3000, help="Pre-generated user pool size")
    parser.add_argument("--num-merchants", type=int, default=200, help="Merchant pool size")
    parser.add_argument("--num-cities", type=int, default=50, help="City pool size")
    parser.add_argument(
        "--ground-truth-path",
        default=os.getenv("GROUND_TRUTH_PATH", "/evaluation/ground_truth.jsonl"),
        help="Output JSONL file for hidden ground-truth labels",
    )
    parser.add_argument(
        "--events-out-path",
        default=None,
        help="Optional JSONL path to mirror emitted events (useful for batch baseline)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Generate events without connecting to Kafka",
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument(
        "--log-interval",
        type=float,
        default=5.0,
        help="Progress log interval in seconds",
    )

    args = parser.parse_args(argv)
    config = ProducerConfig(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        rate=args.rate,
        duration=args.duration,
        total_events=args.total_events,
        fraud_rate=args.fraud_rate,
        noise_rate=args.noise_rate,
        jitter_rate=args.jitter_rate,
        num_users=args.num_users,
        num_merchants=args.num_merchants,
        num_cities=args.num_cities,
        ground_truth_path=args.ground_truth_path,
        events_out_path=args.events_out_path,
        dry_run=args.dry_run,
        seed=args.seed,
        log_interval=args.log_interval,
    )
    config.validate()
    return config
