import time

import httpx
import pytest

from app.services.replication_lag_collector import collect_replication_lag
from app.services.replication_health_collector import collect_replication_health


def make_client(value, offset=0, status_code=200):
    def handler(request):
        if status_code != 200:
            return httpx.Response(status_code)

        return httpx.Response(200, json={
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [{
                    "metric": {"instance": "standby-db"},
                    "value": [time.time() + offset, str(value)],
                }],
            },
        })

    return httpx.Client(transport=httpx.MockTransport(handler))


@pytest.mark.parametrize(
    "value, offset, expected",
    [
        (2.0, 0, 2.0),
        (0.0, 0, 0.0),
        (5.0, 0, 5.0),
        (2.0, -60, None),
        (2.0, 60, None),
        (-1.0, 0, None),
        ("NaN", 0, None),
        ("Infinity", 0, None),
    ],
)
def test_replication_lag(value, offset, expected):
    with make_client(value, offset) as client:
        result = collect_replication_lag(
            client,
            "http://prometheus.test",
            "test_replication_lag",
        )

    assert result == expected


@pytest.mark.parametrize(
    "value, expected",
    [
        (1, True),
        (0, False),
        (2, None),
        ("NaN", None),
        ("Infinity", None),
    ],
)
def test_replication_health(value, expected):
    with make_client(value) as client:
        result = collect_replication_health(
            client,
            "http://prometheus.test",
            "test_replication_health",
        )

    assert result is expected


@pytest.mark.parametrize("collector", [
    collect_replication_lag,
    collect_replication_health,
])
def test_prometheus_http_error(collector):
    with make_client(1, status_code=503) as client:
        result = collector(
            client,
            "http://prometheus.test",
            "test_metric",
        )

    assert result is None
