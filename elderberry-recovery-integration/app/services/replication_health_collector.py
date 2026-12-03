import httpx

from app.services.replication_lag_collector import collect_replication_lag


def collect_replication_health(
    http_client: httpx.Client,
    prometheus_url: str,
    query: str,
    timeout_seconds: float = 5.0,
    max_sample_age_seconds: float = 30.0,
    now: float | None = None,
) -> bool | None:
    """Interpret a validated mock 0/1 replication health metric.

    This does not prove real PostgreSQL replication safety.
    """

    value = collect_replication_lag(
        http_client=http_client,
        prometheus_url=prometheus_url,
        query=query,
        timeout_seconds=timeout_seconds,
        max_sample_age_seconds=max_sample_age_seconds,
        now=now,
    )

    if value is None:
        return None

    if value == 1.0:
        return True

    if value == 0.0:
        return False

    return None
