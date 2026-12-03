from unittest.mock import Mock

import httpx

from app.core.config import RecoverySettings
from app.services.recovery_client_lifecycle import RecoveryClientLifecycle
from app.services.recovery_readiness_provider import RecoveryReadinessProvider


def make_settings():
    return RecoverySettings(
        readiness_collection_enabled=True,
        kubeconfig_path="/tmp/mock-kubeconfig",
        cnpg_namespace="database",
        cnpg_cluster_name="standby-db",
        prometheus_url="http://localhost:9090",
        replication_lag_query="mock_replication_lag",
        replication_health_query="mock_replication_health",
    )


def test_external_http_client_is_not_closed():
    client = Mock(spec=httpx.Client)
    lifecycle = RecoveryClientLifecycle(
        http_client=client,
        owns_http_client=False,
    )

    lifecycle.close()

    client.close.assert_not_called()
    assert lifecycle.http_client is client


def test_owned_http_client_is_closed():
    client = Mock(spec=httpx.Client)
    lifecycle = RecoveryClientLifecycle(
        http_client=client,
        owns_http_client=True,
    )

    lifecycle.close()
    lifecycle.close()

    client.close.assert_called_once_with()
    assert lifecycle.http_client is None


def test_context_manager_closes_owned_client():
    client = Mock(spec=httpx.Client)

    with RecoveryClientLifecycle(
        http_client=client,
        owns_http_client=True,
    ) as lifecycle:
        assert lifecycle.http_client is client

    client.close.assert_called_once_with()
    assert lifecycle.http_client is None


def test_lifecycle_creates_provider():
    core_api = Mock()
    custom_api = Mock()
    http_client = Mock(spec=httpx.Client)

    lifecycle = RecoveryClientLifecycle(
        core_v1_api=core_api,
        custom_objects_api=custom_api,
        http_client=http_client,
    )

    provider = lifecycle.create_provider(make_settings())

    assert isinstance(provider, RecoveryReadinessProvider)
    assert provider.core_v1_api is core_api
    assert provider.custom_objects_api is custom_api
    assert provider.http_client is http_client
