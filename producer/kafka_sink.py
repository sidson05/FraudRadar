"""Kafka producer sink, dry-run sink, and buffered JSONL file writers."""

from __future__ import annotations

import os
from typing import Protocol

import orjson


class EventSink(Protocol):
    def send(self, event: dict) -> None: ...
    def flush(self) -> None: ...
    def close(self) -> None: ...


class JsonlFileWriter:
    """Fast buffered JSONL writer backed by orjson."""

    def __init__(self, path: str, buffer_size: int = 1024 * 64) -> None:
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.path = path
        self._fh = open(path, "wb", buffering=buffer_size)

    def write(self, record: dict) -> None:
        self._fh.write(orjson.dumps(record))
        self._fh.write(b"\n")

    def flush(self) -> None:
        self._fh.flush()

    def close(self) -> None:
        self._fh.flush()
        self._fh.close()


class DryRunSink:
    """No-op sink (with optional JSONL mirror) for local benchmarking without Kafka."""

    def __init__(self, events_out_path: str | None = None) -> None:
        self.sent_count = 0
        self._mirror = JsonlFileWriter(events_out_path) if events_out_path else None

    def send(self, event: dict) -> None:
        _ = orjson.dumps(event)
        if self._mirror is not None:
            self._mirror.write(event)
        self.sent_count += 1

    def flush(self) -> None:
        if self._mirror is not None:
            self._mirror.flush()

    def close(self) -> None:
        if self._mirror is not None:
            self._mirror.close()


class KafkaEventSink:
    """High-throughput Kafka sink using confluent-kafka with batching and compression."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        events_out_path: str | None = None,
    ) -> None:
        from confluent_kafka import Producer

        self.topic = topic
        self.sent_count = 0
        self.delivery_errors = 0
        self._mirror = JsonlFileWriter(events_out_path) if events_out_path else None
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "linger.ms": 10,
                "batch.size": 65536,
                "compression.type": "lz4",
                "acks": "1",
                "queue.buffering.max.messages": 200000,
            }
        )

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.delivery_errors += 1

    def send(self, event: dict) -> None:
        payload = orjson.dumps(event)
        key = event["user_id"].encode("utf-8")

        while True:
            try:
                self._producer.produce(
                    topic=self.topic,
                    key=key,
                    value=payload,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                self._producer.poll(0.01)

        if self._mirror is not None:
            self._mirror.write(event)

        self.sent_count += 1
        if self.sent_count % 500 == 0:
            self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(15.0)
        if self._mirror is not None:
            self._mirror.flush()

    def close(self) -> None:
        self.flush()
        if self._mirror is not None:
            self._mirror.close()
