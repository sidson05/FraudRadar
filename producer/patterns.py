"""Event builders for normal traffic, out-of-order jitter, fraud patterns, and borderline noise."""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timedelta, timezone

from .pools import ReferencePools, UserProfile

BURST_REASON = "BURST"
FAILED_PAYMENTS_REASON = "REPEATED_FAILED_PAYMENTS"
ABNORMAL_AMOUNT_REASON = "ABNORMAL_AMOUNT"

EventPair = tuple[dict, dict]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def format_iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def make_event(
    user: UserProfile,
    amount: float,
    payment_status: str,
    merchant: str,
    city: str,
    event_time: datetime,
    produced_at: datetime,
) -> dict:
    return {
        "txn_id": uuid.uuid4().hex,
        "user_id": user.user_id,
        "amount": amount,
        "payment_status": payment_status,
        "merchant": merchant,
        "city": city,
        "event_time": format_iso_utc(event_time),
        "produced_at": format_iso_utc(produced_at),
    }


def make_ground_truth(
    event: dict,
    is_fraud: bool,
    injected_reason: str | None,
) -> dict:
    return {
        "txn_id": event["txn_id"],
        "is_fraud": is_fraud,
        "injected_reason": injected_reason,
        "event_time": event["event_time"],
    }


def _normal_amount(rng: random.Random, baseline_avg: float) -> float:
    return round(max(1.0, baseline_avg * rng.uniform(0.3, 2.5)), 2)


def _pick_city(rng: random.Random, user: UserProfile, pools: ReferencePools) -> str:
    return user.home_city if rng.random() < 0.90 else rng.choice(pools.cities)


def _build_sequence(
    rng: random.Random,
    pools: ReferencePools,
    now: datetime,
    count: int,
    payment_status: str,
    is_fraud: bool,
    reason: str | None,
    window_span_sec: int = 90,
) -> list[EventPair]:
    """Emit `count` monotonically ordered events for one user within `window_span_sec`."""
    user = rng.choice(pools.users)
    city = user.home_city
    offsets = sorted(rng.uniform(0.0, float(window_span_sec)) for _ in range(count))
    start_time = now - timedelta(seconds=window_span_sec)

    pairs: list[EventPair] = []
    for offset in offsets:
        event_time = start_time + timedelta(seconds=offset)
        event = make_event(
            user=user,
            amount=_normal_amount(rng, user.baseline_avg),
            payment_status=payment_status,
            merchant=rng.choice(pools.merchants),
            city=city,
            event_time=event_time,
            produced_at=now,
        )
        pairs.append((event, make_ground_truth(event, is_fraud=is_fraud, injected_reason=reason)))
    return pairs


def build_normal_event(
    rng: random.Random,
    pools: ReferencePools,
    now: datetime,
    jitter_rate: float = 0.05,
) -> tuple[EventPair, UserProfile]:
    """Build a single legitimate transaction, occasionally delayed out-of-order."""
    user = rng.choice(pools.users)
    event_time = now
    if rng.random() < jitter_rate:
        event_time = now - timedelta(seconds=rng.uniform(30.0, 180.0))

    status = "SUCCESS" if rng.random() < 0.98 else "FAILED"
    event = make_event(
        user=user,
        amount=_normal_amount(rng, user.baseline_avg),
        payment_status=status,
        merchant=rng.choice(pools.merchants),
        city=_pick_city(rng, user, pools),
        event_time=event_time,
        produced_at=now,
    )
    user.normal_txn_count += 1
    return (event, make_ground_truth(event, is_fraud=False, injected_reason=None)), user


def build_burst_fraud(
    rng: random.Random,
    pools: ReferencePools,
    now: datetime,
) -> list[EventPair]:
    """5-7 transactions from the same user inside a <2-minute window."""
    count = rng.randint(5, 7)
    return _build_sequence(
        rng=rng,
        pools=pools,
        now=now,
        count=count,
        payment_status="SUCCESS",
        is_fraud=True,
        reason=BURST_REASON,
    )


def build_failed_payment_fraud(
    rng: random.Random,
    pools: ReferencePools,
    now: datetime,
) -> list[EventPair]:
    """3-5 repeated FAILED payments from the same user inside a <2-minute window."""
    count = rng.randint(3, 5)
    return _build_sequence(
        rng=rng,
        pools=pools,
        now=now,
        count=count,
        payment_status="FAILED",
        is_fraud=True,
        reason=FAILED_PAYMENTS_REASON,
    )


def build_abnormal_amount_fraud(
    rng: random.Random,
    pools: ReferencePools,
    user: UserProfile,
    now: datetime,
) -> EventPair:
    """Single transaction exceeding 10x the user's baseline average."""
    amount = round(user.baseline_avg * rng.uniform(11.5, 22.0), 2)
    event = make_event(
        user=user,
        amount=amount,
        payment_status="SUCCESS",
        merchant=rng.choice(pools.merchants),
        city=rng.choice(pools.cities),
        event_time=now,
        produced_at=now,
    )
    return event, make_ground_truth(event, is_fraud=True, injected_reason=ABNORMAL_AMOUNT_REASON)


def build_borderline_noise(
    rng: random.Random,
    pools: ReferencePools,
    now: datetime,
) -> list[EventPair]:
    """Non-fraud traffic just below rule thresholds (4 rapid orders or 2 failed retries)."""
    if rng.random() < 0.5:
        return _build_sequence(
            rng=rng,
            pools=pools,
            now=now,
            count=4,
            payment_status="SUCCESS",
            is_fraud=False,
            reason=None,
        )
    return _build_sequence(
        rng=rng,
        pools=pools,
        now=now,
        count=2,
        payment_status="FAILED",
        is_fraud=False,
        reason=None,
    )
