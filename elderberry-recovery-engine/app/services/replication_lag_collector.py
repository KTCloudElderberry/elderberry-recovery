import math
import time

import httpx


def collect_replication_lag(
    http_client: httpx.Client,
    prometheus_url: str,
    query: str,
    timeout_seconds: float = 5.0,
    max_sample_age_seconds: float = 30.0,
    now: float | None = None,
) -> float | None:
    """Read one fresh Prometheus sample; never modify infrastructure."""

    if not prometheus_url or not prometheus_url.strip():
        raise ValueError("Prometheus URL must not be empty")

    if not query or not query.strip():
        raise ValueError("Prometheus query must not be empty")

    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ValueError("Timeout must be finite and positive")

    if (
        not math.isfinite(max_sample_age_seconds)
        or max_sample_age_seconds < 0
    ):
        raise ValueError("Maximum sample age must be finite and non-negative")

    if now is not None:
        if not isinstance(now, (int, float)) or not math.isfinite(now):
            raise ValueError("Current time must be finite")

    try:
        response = http_client.get(
            prometheus_url.rstrip("/") + "/api/v1/query",
            params={"query": query},
            timeout=timeout_seconds,
        )
        response.raise_for_status()
        payload = response.json()
    except (httpx.HTTPError, ValueError):
        return None

    if not isinstance(payload, dict):
        return None

    if payload.get("status") != "success":
        return None

    data = payload.get("data")

    if not isinstance(data, dict) or data.get("resultType") != "vector":
        return None

    results = data.get("result")

    if not isinstance(results, list) or len(results) != 1:
        return None

    sample = results[0]

    if not isinstance(sample, dict):
        return None

    value = sample.get("value")

    if not isinstance(value, list) or len(value) != 2:
        return None

    try:
        timestamp = float(value[0])
        lag_seconds = float(value[1])
    except (TypeError, ValueError, OverflowError):
        return None

    if not math.isfinite(timestamp) or not math.isfinite(lag_seconds):
        return None

    if lag_seconds < 0:
        return None

    current_time = time.time() if now is None else now
    sample_age = current_time - timestamp

    if sample_age < 0 or sample_age > max_sample_age_seconds:
        return None

    return lag_seconds
