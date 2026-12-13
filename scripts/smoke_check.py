"""Live HTTP smoke-check script for verifying FraudRadar API and pipeline output."""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request


def fetch_json(url: str, timeout: float = 5.0) -> dict:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        if resp.status >= 400:
            raise RuntimeError(f"HTTP {resp.status} from {url}")
        return json.loads(resp.read().decode("utf-8"))


def run_smoke_check(base_url: str, timeout: float = 5.0) -> dict:
    base = base_url.rstrip("/")
    health = fetch_json(f"{base}/health", timeout=timeout)
    if health.get("status") != "ok":
        raise RuntimeError(f"Unexpected /health payload: {health}")

    stats = fetch_json(f"{base}/stats", timeout=timeout)
    flagged = fetch_json(f"{base}/flagged?limit=5", timeout=timeout)
    return {"health": health, "stats": stats, "sample_flagged_count": flagged.get("count", 0)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify FraudRadar live API endpoints")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--timeout", type=float, default=5.0)
    args = parser.parse_args(argv)

    try:
        report = run_smoke_check(args.base_url, timeout=args.timeout)
    except (urllib.error.URLError, RuntimeError, ValueError) as exc:
        print(f"[smoke-check] FAILED: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
