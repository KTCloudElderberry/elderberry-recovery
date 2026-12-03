"""HTTP tests for administrator-only HOLD reevaluation."""

from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from app.db import database
from app.db.database import init_db
from app.main import app


@pytest.fixture
def environment(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "true")
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "false")
    monkeypatch.setenv("ELDERBERRY_NOTIFICATION_WORKER_ENABLED", "false")

    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "reevaluation_api_test.db",
    )
    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_API_KEY",
        "test-admin-secret",
    )
    monkeypatch.setenv(
        "ELDERBERRY_DIAGNOSIS_API_KEY",
        "different-diagnosis-secret",
    )
    init_db()
    return TestClient(app)


def create_incident(status="HOLD", incident_status="OPEN"):
    event_id = str(uuid4())
    incident_id = f"inc-{uuid4()}"

    with database.get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_events
            (event_id, incident_id, failure_type, source,
             detected_at, description, status, reason,
             incident_status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                incident_id,
                "SITE_OUTAGE",
                "test",
                "2026-11-20T15:00:00+09:00",
                "API test",
                status,
                "Original reason",
                incident_status,
            ),
        )

    return event_id, incident_id


def admin_headers():
    return {"X-Admin-API-Key": "test-admin-secret"}


def state_of(event_id):
    with database.get_connection() as connection:
        row = connection.execute(
            """
            SELECT status, reason, incident_status
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()
        return dict(row)


def log_count():
    with database.get_connection() as connection:
        return connection.execute(
            "SELECT COUNT(*) FROM incident_reevaluation_logs"
        ).fetchone()[0]


def test_post_requires_admin_key(environment):
    _, incident_id = create_incident()

    response = environment.post(
        f"/api/v1/incidents/{incident_id}/reevaluate"
    )

    assert response.status_code == 401
    assert log_count() == 0


def test_post_rejects_wrong_admin_key(environment):
    _, incident_id = create_incident()

    response = environment.post(
        f"/api/v1/incidents/{incident_id}/reevaluate",
        headers={"X-Admin-API-Key": "wrong"},
    )

    assert response.status_code == 401
    assert log_count() == 0


def test_post_requires_admin_configuration(
    environment,
    monkeypatch,
):
    _, incident_id = create_incident()
    monkeypatch.delenv("ELDERBERRY_ADMIN_API_KEY")

    response = environment.post(
        f"/api/v1/incidents/{incident_id}/reevaluate",
        headers=admin_headers(),
    )

    assert response.status_code == 503
    assert log_count() == 0


def test_post_open_hold_records_without_state_change(environment):
    event_id, incident_id = create_incident()
    before = state_of(event_id)

    response = environment.post(
        f"/api/v1/incidents/{incident_id}/reevaluate",
        headers=admin_headers(),
    )

    assert response.status_code == 200
    body = response.json()
    assert body["incident_id"] == incident_id
    assert body["result"] == "HOLD"
    assert body["recovery_status"] == "HOLD"
    assert body["actor"] == "admin"
    assert state_of(event_id) == before
    assert log_count() == 1


def test_post_closed_incident_returns_409(environment):
    _, incident_id = create_incident(
        incident_status="CLOSED"
    )

    response = environment.post(
        f"/api/v1/incidents/{incident_id}/reevaluate",
        headers=admin_headers(),
    )

    assert response.status_code == 409
    assert log_count() == 0


def test_post_non_hold_returns_409(environment):
    _, incident_id = create_incident(status="RECOVERING")

    response = environment.post(
        f"/api/v1/incidents/{incident_id}/reevaluate",
        headers=admin_headers(),
    )

    assert response.status_code == 409
    assert log_count() == 0


def test_post_active_lock_returns_409(environment):
    event_id, incident_id = create_incident()

    with database.get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_execution_locks
            (lock_name, event_id, acquired_at)
            VALUES (?, ?, ?)
            """,
            (
                "GLOBAL_RECOVERY",
                event_id,
                "2026-11-20T15:00:00+09:00",
            ),
        )

    response = environment.post(
        f"/api/v1/incidents/{incident_id}/reevaluate",
        headers=admin_headers(),
    )

    assert response.status_code == 409
    assert log_count() == 0


def test_post_unknown_incident_returns_404(environment):
    response = environment.post(
        "/api/v1/incidents/unknown/reevaluate",
        headers=admin_headers(),
    )

    assert response.status_code == 404


def test_get_history_requires_admin_key(environment):
    _, incident_id = create_incident()

    response = environment.get(
        f"/api/v1/incidents/{incident_id}/reevaluations"
    )

    assert response.status_code == 401


def test_get_history_returns_ordered_records(environment):
    _, incident_id = create_incident()
    url = f"/api/v1/incidents/{incident_id}"

    first = environment.post(
        url + "/reevaluate",
        headers=admin_headers(),
    )
    second = environment.post(
        url + "/reevaluate",
        headers=admin_headers(),
    )

    assert first.status_code == 200
    assert second.status_code == 200

    response = environment.get(
        url + "/reevaluations",
        headers=admin_headers(),
    )

    assert response.status_code == 200
    history = response.json()
    assert len(history) == 2
    assert history[0]["id"] == first.json()["id"]
    assert history[1]["id"] == second.json()["id"]


def test_get_unknown_incident_returns_404(environment):
    response = environment.get(
        "/api/v1/incidents/unknown/reevaluations",
        headers=admin_headers(),
    )

    assert response.status_code == 404


def test_get_history_does_not_change_state(environment):
    event_id, incident_id = create_incident()
    before = state_of(event_id)

    response = environment.get(
        f"/api/v1/incidents/{incident_id}/reevaluations",
        headers=admin_headers(),
    )

    assert response.status_code == 200
    assert response.json() == []
    assert state_of(event_id) == before
    assert log_count() == 0
