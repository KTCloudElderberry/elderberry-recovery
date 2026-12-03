from datetime import datetime, timezone
from unittest.mock import Mock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.db.database as database
from app.api import recovery
from app.core.config import RecoverySettings
from app.models.readiness import ReadinessStatus, StandbyReadinessResult
from app.services.recovery_client_lifecycle import RecoveryClientLifecycle


ADMIN_KEY = "test-recovery-evaluation-admin-key"
DIAGNOSIS_KEY = "test-recovery-evaluation-diagnosis-key"


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_API_KEY", ADMIN_KEY)
    monkeypatch.setenv("ELDERBERRY_DIAGNOSIS_API_KEY", DIAGNOSIS_KEY)
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "true")
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "false")
    monkeypatch.setenv("ELDERBERRY_NOTIFICATION_WORKER_ENABLED", "false")

    monkeypatch.setattr(database, "DB_PATH", tmp_path / "api_lifecycle.db")
    database.init_db()


def configured_settings():
    return RecoverySettings(
        readiness_collection_enabled=True,
        kubeconfig_path="/mock/kubeconfig",
        cnpg_namespace="database",
        cnpg_cluster_name="standby-db",
        prometheus_url="http://mock-prometheus:9090",
        replication_lag_query="mock_lag",
        replication_health_query="mock_health",
    )


@pytest.mark.parametrize(
    "failure_type,expected_calls",
    [
        ("SITE_OUTAGE", 1),
        ("RECOVERY_UNAVAILABLE", 0),
    ],
)
def test_api_recovery_lifecycle(
    isolated_db, monkeypatch, failure_type, expected_calls
):
    settings = configured_settings()
    kube_client = Mock()
    http_client = Mock()

    readiness = StandbyReadinessResult(
        status=ReadinessStatus.READY,
        ready=True,
        reasons=[],
    )
    provider = Mock(return_value=readiness)

    lifecycle = RecoveryClientLifecycle(
        core_v1_api=Mock(),
        custom_objects_api=Mock(),
        http_client=http_client,
        owns_http_client=True,
        kube_api_client=kube_client,
        owns_kube_api_client=True,
    )

    factory = Mock(return_value=lifecycle)

    monkeypatch.setattr(
        recovery, "load_recovery_settings", lambda: settings
    )
    monkeypatch.setattr(recovery, "create_recovery_clients", factory)
    monkeypatch.setattr(lifecycle, "create_provider", Mock(return_value=provider))

    app = FastAPI()
    app.include_router(recovery.router)

    event_id = str(uuid4())

    with TestClient(app, headers={"X-Admin-API-Key": ADMIN_KEY}) as client:
        response = client.post(
            "/api/v1/recovery/evaluate",
            json={
                "event": {
                    "event_id": event_id,
                    "failure_type": failure_type,
                    "source": "pytest-lifecycle",
                    "detected_at": datetime.now(timezone.utc).isoformat(),
                    "description": "Mock lifecycle integration test",
                },
                "context": {
                    "recovery_site_available": True,
                    "primary_fenced": True,
                    "replication_healthy": True,
                },
                "mode": "AUTO",
            },
        )

    assert response.status_code == 200, response.text
    assert response.json()["status"] == "HOLD"

    factory.assert_called_once_with(settings)
    assert provider.call_count == expected_calls

    http_client.close.assert_called_once_with()
    kube_client.close.assert_called_once_with()

    with database.get_connection() as connection:
        event = connection.execute(
            "SELECT status FROM recovery_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()

        audit = connection.execute(
            """
            SELECT from_status, to_status
            FROM recovery_audit_logs
            WHERE event_id = ?
            ORDER BY id
            """,
            (event_id,),
        ).fetchall()

        lock_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_execution_locks"
        ).fetchone()[0]

    assert event is not None
    assert event["status"] == "HOLD"
    assert [(row["from_status"], row["to_status"]) for row in audit] == [
        (None, "DETECTED"),
        ("DETECTED", "VALIDATING"),
        ("VALIDATING", "HOLD"),
    ]
    assert lock_count == 0
