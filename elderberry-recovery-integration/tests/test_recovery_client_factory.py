from unittest.mock import Mock

import pytest

from app.core.config import RecoverySettings
from app.services.recovery_client_factory import create_recovery_clients


def configured_settings():
    return RecoverySettings(
        readiness_collection_enabled=True,
        kubeconfig_path="/mock/kubeconfig",
        cnpg_namespace="database",
        cnpg_cluster_name="standby-db",
        prometheus_url="http://mock-prometheus:9090",
        replication_lag_query="mock_replication_lag",
        replication_health_query="mock_replication_health",
    )


def test_disabled_settings_skip_client_creation():
    kube_factory = Mock()
    http_factory = Mock()

    result = create_recovery_clients(
        RecoverySettings(),
        kube_client_factory=kube_factory,
        http_client_factory=http_factory,
    )

    assert result is None
    kube_factory.assert_not_called()
    http_factory.assert_not_called()


def test_incomplete_settings_skip_client_creation():
    kube_factory = Mock()
    http_factory = Mock()

    result = create_recovery_clients(
        RecoverySettings(readiness_collection_enabled=True),
        kube_client_factory=kube_factory,
        http_client_factory=http_factory,
    )

    assert result is None
    kube_factory.assert_not_called()
    http_factory.assert_not_called()


def test_successful_client_creation():
    kube_client = Mock()
    http_client = Mock()

    lifecycle = create_recovery_clients(
        configured_settings(),
        kube_client_factory=Mock(return_value=kube_client),
        http_client_factory=Mock(return_value=http_client),
    )

    assert lifecycle is not None
    assert lifecycle.kube_api_client is kube_client
    assert lifecycle.http_client is http_client
    assert lifecycle.owns_kube_api_client is True
    assert lifecycle.owns_http_client is True

    lifecycle.close()

    kube_client.close.assert_called_once_with()
    http_client.close.assert_called_once_with()


def test_kubernetes_api_objects_share_client():
    kube_client = Mock()

    lifecycle = create_recovery_clients(
        configured_settings(),
        kube_client_factory=Mock(return_value=kube_client),
        http_client_factory=Mock(return_value=Mock()),
    )

    assert lifecycle.core_v1_api.api_client is kube_client
    assert lifecycle.custom_objects_api.api_client is kube_client

    lifecycle.close()


def test_http_initialization_failure_closes_kube_client():
    kube_client = Mock()

    with pytest.raises(RuntimeError, match="Mock HTTP initialization failure"):
        create_recovery_clients(
            configured_settings(),
            kube_client_factory=Mock(return_value=kube_client),
            http_client_factory=Mock(
                side_effect=RuntimeError("Mock HTTP initialization failure")
            ),
        )

    kube_client.close.assert_called_once_with()
