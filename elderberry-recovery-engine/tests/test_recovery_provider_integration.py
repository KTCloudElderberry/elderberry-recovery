import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import httpx
import pytest

from app.core.safety import SafetyContext
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryStatus
from app.services.recovery_evaluation_service import evaluate_recovery_event
from app.services.recovery_readiness_provider import RecoveryReadinessProvider


def make_event(failure_type):
    return FailureEvent(
        event_id=uuid4(),
        failure_type=failure_type,
        source="pytest-provider-integration",
        detected_at=datetime.now(timezone.utc),
        description="Provider integration test",
    )


def make_context():
    return SafetyContext(
        recovery_site_available=True,
        primary_fenced=True,
        replication_healthy=True,
    )


@pytest.mark.parametrize(
    "failure_type,node_status,expected_reason",
    [
        (FailureType.SITE_OUTAGE, "True", "trusted infrastructure evidence"),
        (FailureType.SITE_OUTAGE, "False", "not ready"),
        (FailureType.RECOVERY_UNAVAILABLE, "True", "Recovery site unavailable"),
    ],
)
def test_recovery_with_mock_collectors(
    failure_type, node_status, expected_reason
):
    core_api = Mock()
    core_api.list_node.return_value = SimpleNamespace(
        items=[
            SimpleNamespace(
                status=SimpleNamespace(
                    conditions=[
                        SimpleNamespace(type="Ready", status=node_status)
                    ]
                )
            )
        ]
    )

    cnpg_api = Mock()
    cnpg_api.get_namespaced_custom_object.return_value = {
        "spec": {"instances": 2},
        "status": {
            "readyInstances": 2,
            "phase": "Cluster in healthy state",
        },
    }

    def handler(request):
        query = request.url.params.get("query")
        value = 2.0 if query == "replication_lag" else 1

        return httpx.Response(200, json={
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [{
                    "metric": {"instance": "standby-db"},
                    "value": [time.time(), str(value)],
                }],
            },
        })

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = RecoveryReadinessProvider(
            core_v1_api=core_api,
            custom_objects_api=cnpg_api,
            http_client=client,
            namespace="database",
            cluster_name="standby-db",
            prometheus_url="http://prometheus.test",
            replication_lag_query="replication_lag",
            replication_health_query="replication_health",
        )

        state, history = evaluate_recovery_event(
            make_event(failure_type),
            make_context(),
            readiness_provider=provider,
        )

    assert state.status == RecoveryStatus.HOLD
    assert expected_reason in state.reason
    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    ]

    if failure_type == FailureType.RECOVERY_UNAVAILABLE:
        core_api.list_node.assert_not_called()
        cnpg_api.get_namespaced_custom_object.assert_not_called()
    else:
        core_api.list_node.assert_called_once()
        cnpg_api.get_namespaced_custom_object.assert_called_once()


def test_recovery_collector_error_fails_closed():
    core_api = Mock()
    core_api.list_node.side_effect = RuntimeError("K3s API unavailable")

    with httpx.Client(transport=httpx.MockTransport(
        lambda request: httpx.Response(503)
    )) as client:
        provider = RecoveryReadinessProvider(
            core_v1_api=core_api,
            custom_objects_api=Mock(),
            http_client=client,
            namespace="database",
            cluster_name="standby-db",
            prometheus_url="http://prometheus.test",
            replication_lag_query="replication_lag",
            replication_health_query="replication_health",
        )

        state, _ = evaluate_recovery_event(
            make_event(FailureType.SITE_OUTAGE),
            make_context(),
            readiness_provider=provider,
        )

    assert state.status == RecoveryStatus.HOLD
    assert "could not be verified" in state.reason
