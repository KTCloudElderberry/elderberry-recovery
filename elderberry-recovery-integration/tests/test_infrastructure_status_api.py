from unittest.mock import patch

from fastapi.testclient import TestClient

from app.core.config import RecoverySettings
from app.main import app
from app.models.infrastructure import (
    InfrastructureStatus,
    InfrastructureStatusResponse,
    StandbyInfrastructureStatus,
)


client = TestClient(app)


def configured_settings():
    return RecoverySettings(
        readiness_collection_enabled=True,
        kubeconfig_path="/tmp/test-kubeconfig",
        cnpg_namespace="database",
        cnpg_cluster_name="standby-db",
        prometheus_url="http://prometheus.test",
        replication_lag_query="test_lag",
        replication_health_query="test_health",
    )


def test_infrastructure_status_unconfigured():
    with patch(
        "app.api.infrastructure.load_recovery_settings",
        return_value=RecoverySettings(),
    ):
        response = client.get("/api/v1/infrastructure/status")

    assert response.status_code == 200
    data = response.json()

    assert data["collection_status"] == "UNKNOWN"
    assert data["standby"]["k3s_nodes"] == "UNKNOWN"
    assert data["standby"]["cnpg_cluster"] == "UNKNOWN"
    assert data["standby"]["replication_health"] == "UNKNOWN"
    assert data["standby"]["replication_lag_seconds"] is None
    assert "collected_at" in data


def test_infrastructure_status_client_creation_failure():
    with (
        patch(
            "app.api.infrastructure.load_recovery_settings",
            return_value=configured_settings(),
        ),
        patch(
            "app.api.infrastructure.create_recovery_clients",
            side_effect=RuntimeError("client unavailable"),
        ),
    ):
        response = client.get("/api/v1/infrastructure/status")

    assert response.status_code == 200
    assert response.json()["collection_status"] == "UNKNOWN"


def test_infrastructure_status_collected_response():
    expected = InfrastructureStatusResponse(
        collection_status=InfrastructureStatus.READY,
        standby=StandbyInfrastructureStatus(
            k3s_nodes=InfrastructureStatus.READY,
            cnpg_cluster=InfrastructureStatus.READY,
            replication_health=InfrastructureStatus.READY,
            replication_lag_seconds=0.5,
        ),
        collected_at="2026-11-18T08:00:00Z",
    )

    class FakeLifecycle:
        core_v1_api = object()
        custom_objects_api = object()
        http_client = object()

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_value, traceback):
            return False

    with (
        patch(
            "app.api.infrastructure.load_recovery_settings",
            return_value=configured_settings(),
        ),
        patch(
            "app.api.infrastructure.create_recovery_clients",
            return_value=FakeLifecycle(),
        ),
        patch(
            "app.api.infrastructure.collect_infrastructure_status",
            return_value=expected,
        ) as collector,
    ):
        response = client.get("/api/v1/infrastructure/status")

    assert response.status_code == 200
    assert response.json()["collection_status"] == "READY"
    assert response.json()["standby"]["replication_lag_seconds"] == 0.5
    collector.assert_called_once()
