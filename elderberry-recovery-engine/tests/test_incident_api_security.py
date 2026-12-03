"""HTTP security tests for administrator incident closure."""

from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.incidents import router
from app.db import database
from app.db.database import init_db


@pytest.fixture
def api_context(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "true")
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "false")
    monkeypatch.setenv("ELDERBERRY_NOTIFICATION_WORKER_ENABLED", "false")

    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "incident_api_security.db",
    )

    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_API_KEY",
        "admin-test-secret",
    )
    monkeypatch.setenv(
        "ELDERBERRY_DIAGNOSIS_API_KEY",
        "diagnosis-test-secret",
    )

    init_db()

    event_id = str(uuid4())
    incident_id = f"inc-{uuid4()}"

    with database.get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_events
            (event_id, incident_id, failure_type,
             source, detected_at, description, status, reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                incident_id,
                "SITE_OUTAGE",
                "test",
                "2026-11-20T14:00:00+09:00",
                "API security test",
                "HOLD",
                "Safety gate denied",
            ),
        )

    app = FastAPI()
    app.include_router(router)

    with TestClient(app) as client:
        yield client, event_id, incident_id


def endpoint(incident_id):
    return f"/api/v1/incidents/{incident_id}/close"


def auth_headers():
    return {"X-Admin-API-Key": "admin-test-secret"}


def assert_unchanged(event_id):
    with database.get_connection() as connection:
        event = connection.execute(
            """
            SELECT incident_status
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

        count = connection.execute(
            """
            SELECT COUNT(*)
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()[0]

    assert event["incident_status"] == "OPEN"
    assert count == 0


def test_missing_admin_key(api_context):
    client, event_id, incident_id = api_context

    response = client.post(
        endpoint(incident_id),
        json={"reason": "Reviewed"},
    )

    assert response.status_code == 401
    assert_unchanged(event_id)


def test_invalid_admin_key(api_context):
    client, event_id, incident_id = api_context

    response = client.post(
        endpoint(incident_id),
        headers={"X-Admin-API-Key": "wrong-secret"},
        json={"reason": "Reviewed"},
    )

    assert response.status_code == 401
    assert_unchanged(event_id)


def test_missing_server_configuration(api_context, monkeypatch):
    client, event_id, incident_id = api_context

    monkeypatch.delenv(
        "ELDERBERRY_ADMIN_API_KEY",
        raising=False,
    )

    response = client.post(
        endpoint(incident_id),
        headers=auth_headers(),
        json={"reason": "Reviewed"},
    )

    assert response.status_code == 503
    assert_unchanged(event_id)


def test_authenticated_close(api_context):
    client, event_id, incident_id = api_context

    response = client.post(
        endpoint(incident_id),
        headers=auth_headers(),
        json={"reason": "Administrator reviewed incident"},
    )

    assert response.status_code == 200

    result = response.json()

    assert result["incident_status"] == "CLOSED"
    assert result["recovery_status"] == "HOLD"
    assert result["closed_by"] == "admin"

    with database.get_connection() as connection:
        event = connection.execute(
            """
            SELECT incident_status, status, closed_by
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

        audit = connection.execute(
            """
            SELECT actor, to_status
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchall()

    assert event["incident_status"] == "CLOSED"
    assert event["status"] == "HOLD"
    assert event["closed_by"] == "admin"
    assert len(audit) == 1
    assert audit[0]["actor"] == "admin"


def test_duplicate_close_returns_409(api_context):
    client, event_id, incident_id = api_context

    first = client.post(
        endpoint(incident_id),
        headers=auth_headers(),
        json={"reason": "First close"},
    )

    second = client.post(
        endpoint(incident_id),
        headers=auth_headers(),
        json={"reason": "Second close"},
    )

    assert first.status_code == 200
    assert second.status_code == 409


def test_unknown_incident_returns_404(api_context):
    client, _, _ = api_context

    response = client.post(
        endpoint("inc-not-found"),
        headers=auth_headers(),
        json={"reason": "Reviewed"},
    )

    assert response.status_code == 404


def test_actor_spoofing_rejected(api_context):
    client, event_id, incident_id = api_context

    response = client.post(
        endpoint(incident_id),
        headers=auth_headers(),
        json={
            "actor": "fake-admin",
            "reason": "Reviewed",
        },
    )

    assert response.status_code == 422
    assert_unchanged(event_id)
