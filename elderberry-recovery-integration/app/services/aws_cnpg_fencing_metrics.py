"""Read-only corroboration of CNPG fencing."""

import math
import time
from pathlib import Path

import requests
from dotenv import dotenv_values


SELECTOR = (
    '{namespace="database",cluster="coupon-db",'
    'env="aws",job="cnpg"}'
)

MAX_AGE_SECONDS = 30


def prometheus_url():
    for path in (
        Path(__file__).resolve().parents[2] / ".env",
        Path.home() / "elderberry-recovery-engine/.env",
    ):
        config = dotenv_values(path)

        for key in (
            "ELDERBERRY_PROMETHEUS_URL",
            "PROMETHEUS_URL",
        ):
            if config.get(key):
                return config[key].rstrip("/")

    raise RuntimeError("PROMETHEUS_URL_UNAVAILABLE")


def query_metric(url, expression, evaluated_at):
    response = requests.get(
        url + "/api/v1/query",
        params={
            "query": expression,
            "time": evaluated_at,
        },
        timeout=5,
    )

    response.raise_for_status()
    payload = response.json()

    if (
        payload["status"] != "success"
        or payload["data"]["resultType"] != "vector"
        or payload.get("warnings")
    ):
        raise RuntimeError("PROMETHEUS_QUERY_INVALID")

    return payload["data"]["result"]


def observe_fencing_metrics():
    url = prometheus_url()
    evaluated_at = time.time()

    expressions = {
        "fencing": "cnpg_collector_fencing_on" + SELECTOR,
        "fencing_timestamp": (
            "timestamp(cnpg_collector_fencing_on"
            + SELECTOR + ")"
        ),
        "up": "up" + SELECTOR,
        "up_timestamp": "timestamp(up" + SELECTOR + ")",
    }

    results = {
        name: query_metric(url, query, evaluated_at)
        for name, query in expressions.items()
    }

    return results


def validate_fencing_metrics(pods, metrics, *, now=None):
    """Corroborating evidence, not execution authorization."""

    try:
        if now is None:
            now = time.time()

        if not math.isfinite(now):
            return False

        if type(pods) is not list or not pods:
            return False

        expected = {}
        created = {}

        for pod in pods:
            name = pod["name"]
            ip = pod["ip"]

            if not name or not ip or name in expected:
                return False

            expected[name] = ip + ":9187"

            born = pod.get("created_at")

            if (
                type(born) not in (int, float)
                or not math.isfinite(born)
                or not 0 < born <= now
            ):
                return False

            created[name] = born

        if len(set(expected.values())) != len(expected):
            return False

        indexed = {}

        for key in (
            "fencing",
            "fencing_timestamp",
            "up",
            "up_timestamp",
        ):
            values = {}

            for row in metrics[key]:
                labels = row["metric"]
                name = labels["pod"]

                if (
                    labels["namespace"] != "database"
                    or labels["cluster"] != "coupon-db"
                    or labels["env"] != "aws"
                    or labels["job"] != "cnpg"
                    or name not in expected
                    or name in values
                    or labels["instance"] != expected[name]
                ):
                    return False

                timestamp, value = map(float, row["value"])

                if not all(map(
                    math.isfinite, (timestamp, value)
                )):
                    return False

                if not -2 <= now - timestamp <= MAX_AGE_SECONDS:
                    return False

                values[name] = value

            if set(values) != set(expected):
                return False

            indexed[key] = values

        for name in expected:
            if indexed["fencing"][name] != 1:
                return False

            if indexed["up"][name] != 1:
                return False

            for key in ("fencing_timestamp", "up_timestamp"):
                sample_time = indexed[key][name]

                if sample_time < created[name]:
                    return False

                age = now - sample_time

                if not -2 <= age <= MAX_AGE_SECONDS:
                    return False

        return True

    except Exception:
        return False
