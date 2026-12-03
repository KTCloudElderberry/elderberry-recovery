import time
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

from app.services.standby_readiness_service import (
    evaluate_standby_from_collectors,
)


@pytest.mark.parametrize(
    "k3s,cnpg_ready,lag,health,expected",
    [
        ("True", 2, 2.0, 1, "READY"),
        ("False", 2, 2.0, 1, "NOT_READY"),
        ("True", 1, 2.0, 1, "NOT_READY"),
        ("True", 2, 10.0, 1, "NOT_READY"),
        ("True", 2, 2.0, 0, "NOT_READY"),
        ("Unknown", 2, 2.0, 1, "UNKNOWN"),
        ("True", 2, None, 1, "UNKNOWN"),
        ("True", 2, 2.0, None, "UNKNOWN"),
        ("True", 2, 2.0, 1, "UNKNOWN_HTTP"),
    ],
)
def test_standby_integration(k3s, cnpg_ready, lag, health, expected):
    core_api = Mock()
    core_api.list_node.return_value = SimpleNamespace(
        items=[
            SimpleNamespace(
                status=SimpleNamespace(
                    conditions=[
                        SimpleNamespace(type="Ready", status=k3s)
                    ]
                )
            )
        ]
    )

    cnpg_api = Mock()
    cnpg_api.get_namespaced_custom_object.return_value = {
        "spec": {"instances": 2},
        "status": {
            "readyInstances": cnpg_ready,
            "phase": "Cluster in healthy state",
        },
    }

    def handler(request):
        if expected == "UNKNOWN_HTTP":
            return httpx.Response(503)

        query = request.url.params.get("query")
        value = lag if query == "replication_lag" else health

        if value is None:
            results = []
        else:
            results = [{
                "metric": {"instance": "standby-db"},
                "value": [time.time(), str(value)],
            }]

        return httpx.Response(200, json={
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": results,
            },
        })

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as http_client:
        result = evaluate_standby_from_collectors(
            core_v1_api=core_api,
            custom_objects_api=cnpg_api,
            http_client=http_client,
            namespace="database",
            cluster_name="standby-db",
            prometheus_url="http://prometheus.test",
            replication_lag_query="replication_lag",
            replication_health_query="replication_health",
        )

    expected_status = (
        "UNKNOWN" if expected == "UNKNOWN_HTTP" else expected
    )

    assert result.status.value == expected_status
    assert result.ready is (expected_status == "READY")
