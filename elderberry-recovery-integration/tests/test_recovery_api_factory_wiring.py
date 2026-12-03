from unittest.mock import Mock

import pytest

from app.api import recovery
from app.core.config import RecoverySettings


def make_settings(enabled=False):
    return RecoverySettings(
        readiness_collection_enabled=enabled,
        kubeconfig_path="/tmp/mock-kubeconfig",
        cnpg_namespace="database",
        cnpg_cluster_name="standby-db",
        prometheus_url="http://localhost:9090",
        replication_lag_query="mock_replication_lag",
        replication_health_query="mock_replication_health",
    )


def test_api_factory_disabled_returns_none(monkeypatch):
    settings = make_settings(enabled=False)
    factory = Mock()

    monkeypatch.setattr(recovery, "load_recovery_settings", lambda: settings)
    monkeypatch.setattr(recovery, "create_recovery_clients", factory)

    dependency = recovery.get_readiness_provider()
    assert next(dependency) is None

    with pytest.raises(StopIteration):
        next(dependency)

    factory.assert_not_called()


def test_api_factory_enabled_uses_lifecycle(monkeypatch):
    settings = make_settings(enabled=True)
    expected_provider = Mock()

    lifecycle = Mock()
    lifecycle.__enter__ = Mock(return_value=lifecycle)
    lifecycle.__exit__ = Mock(return_value=False)
    lifecycle.create_provider.return_value = expected_provider

    factory = Mock(return_value=lifecycle)

    monkeypatch.setattr(recovery, "load_recovery_settings", lambda: settings)
    monkeypatch.setattr(recovery, "create_recovery_clients", factory)

    dependency = recovery.get_readiness_provider()
    assert next(dependency) is expected_provider

    factory.assert_called_once_with(settings)
    lifecycle.create_provider.assert_called_once_with(settings)

    with pytest.raises(StopIteration):
        next(dependency)

    lifecycle.__exit__.assert_called_once()


def test_api_factory_initialization_failure_returns_none(monkeypatch):
    settings = make_settings(enabled=True)
    factory = Mock(side_effect=RuntimeError("Mock initialization failure"))

    monkeypatch.setattr(recovery, "load_recovery_settings", lambda: settings)
    monkeypatch.setattr(recovery, "create_recovery_clients", factory)

    dependency = recovery.get_readiness_provider()
    assert next(dependency) is None

    with pytest.raises(StopIteration):
        next(dependency)

    factory.assert_called_once_with(settings)


def test_api_dependency_closes_owned_clients(monkeypatch):
    settings = make_settings(enabled=True)
    kube_client = Mock()
    http_client = Mock()

    from app.services.recovery_client_lifecycle import RecoveryClientLifecycle

    lifecycle = RecoveryClientLifecycle(
        core_v1_api=Mock(),
        custom_objects_api=Mock(),
        http_client=http_client,
        owns_http_client=True,
        kube_api_client=kube_client,
        owns_kube_api_client=True,
    )

    monkeypatch.setattr(recovery, "load_recovery_settings", lambda: settings)
    monkeypatch.setattr(
        recovery, "create_recovery_clients", Mock(return_value=lifecycle)
    )

    dependency = recovery.get_readiness_provider()
    assert next(dependency) is not None

    with pytest.raises(StopIteration):
        next(dependency)

    http_client.close.assert_called_once_with()
    kube_client.close.assert_called_once_with()
