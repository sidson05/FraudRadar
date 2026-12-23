"""Pre-generated reference pools so the producer hot loop avoids Faker overhead."""

from __future__ import annotations

import random
from dataclasses import dataclass

try:
    from faker import Faker
except ImportError:  # pragma: no cover - fallback for minimal host environments
    Faker = None  # type: ignore[assignment]

_FALLBACK_CITIES = (
    "Mumbai", "Delhi", "Bengaluru", "Hyderabad", "Pune", "Chennai", "Kolkata",
    "Ahmedabad", "Jaipur", "Surat", "New York", "San Francisco", "Chicago",
    "Austin", "Seattle", "London", "Manchester", "Toronto", "Singapore", "Tokyo",
)


@dataclass(slots=True)
class UserProfile:
    user_id: str
    baseline_avg: float
    home_city: str
    normal_txn_count: int = 0


@dataclass(frozen=True)
class ReferencePools:
    users: tuple[UserProfile, ...]
    merchants: tuple[str, ...]
    cities: tuple[str, ...]


def build_reference_pools(
    num_users: int = 3000,
    num_merchants: int = 200,
    num_cities: int = 50,
    seed: int = 42,
) -> ReferencePools:
    """Build deterministic user, merchant, and city pools once at startup."""
    rng = random.Random(seed)

    if Faker is not None:
        fake = Faker()
        Faker.seed(seed)
        cities = tuple(fake.city() for _ in range(num_cities))
        merchants = tuple(f"{fake.company()} #{i}" for i in range(1, num_merchants + 1))
    else:
        cities = tuple(
            _FALLBACK_CITIES[i % len(_FALLBACK_CITIES)] + f"_{i}" for i in range(num_cities)
        )
        merchants = tuple(f"Merchant_{i:04d}" for i in range(1, num_merchants + 1))

    users = tuple(
        UserProfile(
            user_id=f"user_{i:05d}",
            baseline_avg=round(rng.uniform(15.0, 250.0), 2),
            home_city=rng.choice(cities),
        )
        for i in range(1, num_users + 1)
    )

    return ReferencePools(users=users, merchants=merchants, cities=cities)
