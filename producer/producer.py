"""CLI entrypoint for the FraudRadar transaction event producer."""

from __future__ import annotations

import signal
import sys
import time

from .config import ProducerConfig, parse_args
from .generator import TransactionStreamGenerator
from .kafka_sink import DryRunSink, EventSink, JsonlFileWriter, KafkaEventSink
from .pools import build_reference_pools
from .rate_limiter import RateLimiter

_BATCH_ACQUIRE_SIZE = 50


def _build_sink(config: ProducerConfig) -> EventSink:
    if config.dry_run:
        return DryRunSink(events_out_path=config.events_out_path)
    return KafkaEventSink(
        bootstrap_servers=config.bootstrap_servers,
        topic=config.topic,
        events_out_path=config.events_out_path,
    )


def run_producer(config: ProducerConfig) -> dict:
    """Run the transaction stream generator until completion or interruption."""
    pools = build_reference_pools(
        num_users=config.num_users,
        num_merchants=config.num_merchants,
        num_cities=config.num_cities,
        seed=config.seed,
    )
    generator = TransactionStreamGenerator(config=config, pools=pools)
    limiter = RateLimiter(target_rate=config.rate)
    sink = _build_sink(config)
    truth_writer = JsonlFileWriter(config.ground_truth_path)

    stop_requested = False

    def _handle_signal(_signum, _frame) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    start = time.perf_counter()
    last_log = start
    batch_size = min(_BATCH_ACQUIRE_SIZE, max(1, config.rate // 20)) if config.rate > 0 else 1
    tokens_remaining = 0

    try:
        while not stop_requested:
            now = time.perf_counter()
            if config.duration is not None and (now - start) >= config.duration:
                break
            if config.total_events is not None and generator.emitted_total >= config.total_events:
                break

            if tokens_remaining == 0:
                to_acquire = batch_size
                if config.total_events is not None:
                    to_acquire = min(
                        to_acquire, config.total_events - generator.emitted_total
                    )
                limiter.acquire(to_acquire)
                tokens_remaining = to_acquire

            event, truth = generator.next_event()
            sink.send(event)
            truth_writer.write(truth)
            tokens_remaining -= 1

            if (now - last_log) >= config.log_interval:
                elapsed = max(1e-6, now - start)
                fraud_pct = (generator.emitted_fraud / generator.emitted_total) * 100.0
                print(
                    f"[producer] emitted={generator.emitted_total:,} "
                    f"rate={generator.emitted_total / elapsed:,.1f}/s "
                    f"fraud={fraud_pct:.2f}%",
                    flush=True,
                )
                last_log = now
    finally:
        sink.close()
        truth_writer.close()

    elapsed = max(1e-6, time.perf_counter() - start)
    fraud_pct = (
        (generator.emitted_fraud / generator.emitted_total) * 100.0
        if generator.emitted_total
        else 0.0
    )
    summary = {
        "total_events": generator.emitted_total,
        "fraud_events": generator.emitted_fraud,
        "fraud_pct": round(fraud_pct, 3),
        "elapsed_sec": round(elapsed, 3),
        "avg_rate_per_sec": round(generator.emitted_total / elapsed, 1),
        "reason_counts": dict(generator.reason_counts),
        "ground_truth_path": config.ground_truth_path,
        "dry_run": config.dry_run,
    }
    print(f"[producer] done: {summary}", flush=True)
    return summary


def main(argv: list[str] | None = None) -> int:
    config = parse_args(argv)
    run_producer(config)
    return 0


if __name__ == "__main__":
    sys.exit(main())
