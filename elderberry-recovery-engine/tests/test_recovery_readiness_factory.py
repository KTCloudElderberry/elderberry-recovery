from unittest.mock import Mock

import httpx

from app.core.config import RecoverySettings
from app.services.recovery_readiness_factory import create_readiness_provider
from app.services.recovery_readiness_provider import RecoveryReadinessProvider


def make_settings(enabled=True):
    return RecoverySettings(
        readiness_collection_enabled=enabled,
        kubeconfig_path="/tmp/test-kubeconfig",
        cnpg_namespace="database",
        cnpg_cluster_name="standby-db",
        prometheus_url="http://localhost:9090",
        replication_lag_query="mock_replication_lag",
        replication_health_query="mock_replication_health",
    )


def test_factory_disabled_returns_none():
    settings = make_settings(enabled=False)

    provider = create_readiness_provider(
        settings,
        core_v1_api=Mock(),
        custom_objects_api=Mock(),
        http_client=Mock(spec=httpx.Client),
    )

    assert provider is None


def test_factory_missing_configuration_returns_none():
    settings = RecoverySettings(
        readiness_collection_enabled=True
    )

    provider = create_readiness_provider(
        settings,
        core_v1_api=Mock(),
        custom_objects_api=Mock(),
        http_client=Mock(spec=httpx.Client),
    )

    assert provider is None


def test_factory_missing_clients_returns_none():
    settings = make_settings()

    provider = create_readiness_provider(settings)

    assert provider is None


def test_factory_creates_provider_with_trusted_clients():
    settings = make_settings()
    core_api = Mock()
    custom_api = Mock()
    http_client = Mock(spec=httpx.Client)

    provider = create_readiness_provider(
        settings,
        core_v1_api=core_api,
        custom_objects_api=custom_api,
        http_client=http_client,
    )

    assert isinstance(provider, RecoveryReadinessProvider)
    assert provider.core_v1_api is core_api
    assert provider.custom_objects_api is custom_api
    assert provider.http_client is http_client
    assert provider.namespace == "database"
    assert provider.cluster_name == "standby-db"
    assert provider.prometheus_url == "http://localhost:9090"
    assert provider.replication_lag_query == "mock_replication_lag"
    assert provider.replication_health_query == "mock_replication_health"
