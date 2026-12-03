from unittest.mock import Mock, patch

import httpx

from app.models.readiness import ReadinessStatus, StandbyReadinessResult
from app.services.recovery_readiness_provider import RecoveryReadinessProvider


def test_provider_delegates_to_standby_service():
    core_api = Mock()
    cnpg_api = Mock()
    http_client = Mock(spec=httpx.Client)

    expected = StandbyReadinessResult(
        status=ReadinessStatus.READY,
        ready=True,
        reasons=["Mock standby readiness"],
    )

    provider = RecoveryReadinessProvider(
        core_v1_api=core_api,
        custom_objects_api=cnpg_api,
        http_client=http_client,
        namespace="database",
        cluster_name="standby-db",
        prometheus_url="http://prometheus.test",
        replication_lag_query="replication_lag",
        replication_health_query="replication_health",
    )

    with patch(
        "app.services.recovery_readiness_provider.evaluate_standby_from_collectors",
        return_value=expected,
    ) as collector_service:
        result = provider()

    assert result == expected
    collector_service.assert_called_once_with(
        core_v1_api=core_api,
        custom_objects_api=cnpg_api,
        http_client=http_client,
        namespace="database",
        cluster_name="standby-db",
        prometheus_url="http://prometheus.test",
        replication_lag_query="replication_lag",
        replication_health_query="replication_health",
        max_replication_lag_seconds=5.0,
    )


def test_provider_propagates_collector_error():
    provider = RecoveryReadinessProvider(
        core_v1_api=Mock(),
        custom_objects_api=Mock(),
        http_client=Mock(spec=httpx.Client),
        namespace="database",
        cluster_name="standby-db",
        prometheus_url="http://prometheus.test",
        replication_lag_query="replication_lag",
        replication_health_query="replication_health",
    )

    with patch(
        "app.services.recovery_readiness_provider.evaluate_standby_from_collectors",
        side_effect=RuntimeError("Collector unavailable"),
    ):
        try:
            provider()
        except RuntimeError:
            pass
        else:
            raise AssertionError("Collector error must propagate")
