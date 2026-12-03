"""HTTP integration tests for administrator-only incident history."""

from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from app.db import database
from app.db.database import init_db
from app.db.incident_repository import close_incident_guarded
from app.main import app
from app.models.incident import IncidentCloseRequest


ADMIN_KEY = "test-admin-history-key"
DIAGNOSIS_KEY = "test-diagnosis-history-key"


@pytest.fixture
def context(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "incident_history_api.db",
    )
    monkeypatch.setenv("ELDERBERRY_ADMIN_API_KEY", ADMIN_KEY)
    monkeypatch.setenv("ELDERBERRY_DIAGNOSIS_API_KEY", DIAGNOSIS_KEY)

    init_db()

    with TestClient(app) as client:
        yield client


def create_incident():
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
                "History API integration test",
                "HOLD",
                "Safety gate denied",
            ),
        )

    return event_id, incident_id


def history_url(incident_id):
    return f"/api/v1/incidents/{incident_id}/history"


def authorized_headers():
    return {"X-Admin-API-Key": ADMIN_KEY}


def test_missing_admin_key_returns_401(context):
    _, incident_id = create_incident()

    response = context.get(history_url(incident_id))

    assert response.status_code == 401


def test_invalid_admin_key_returns_401(context):
    _, incident_id = create_incident()

    response = context.get(
        history_url(incident_id),
        headers={"X-Admin-API-Key": "wrong-key"},
    )

    assert response.status_code == 401


def test_unconfigured_admin_key_returns_503(context, monkeypatch):
    _, incident_id = create_incident()

    monkeypatch.delenv("ELDERBERRY_ADMIN_API_KEY", raising=False)

    response = context.get(
        history_url(incident_id),
        headers=authorized_headers(),
    )

    assert response.status_code == 503


def test_open_incident_returns_empty_history(context):
    _, incident_id = create_incident()

    response = context.get(
        history_url(incident_id),
        headers=authorized_headers(),
    )

    assert response.status_code == 200
    assert response.json() == []


def test_closed_incident_returns_history(context):
    event_id, incident_id = create_incident()

    close_incident_guarded(
        incident_id,
        IncidentCloseRequest(
            actor="test-admin",
            reason="Reviewed and closed",
        ),
    )

    response = context.get(
        history_url(incident_id),
        headers=authorized_headers(),
    )

    assert response.status_code == 200

    history = response.json()

    assert len(history) == 1
    assert history[0]["event_id"] == event_id
    assert history[0]["from_status"] == "OPEN"
    assert history[0]["to_status"] == "CLOSED"
    assert history[0]["actor"] == "test-admin"
    assert history[0]["reason"] == "Reviewed and closed"
    assert history[0]["created_at"]


def test_unknown_incident_returns_404(context):
    response = context.get(
        history_url(f"unknown-{uuid4()}"),
        headers=authorized_headers(),
    )

    assert response.status_code == 404


def test_history_read_does_not_change_recovery_state(context):
    event_id, incident_id = create_incident()

    before = context.get(
        f"/api/v1/recovery/{event_id}",
        headers=authorized_headers(),
    )
    assert before.status_code == 200

    history_response = context.get(
        history_url(incident_id),
        headers=authorized_headers(),
    )

    assert history_response.status_code == 200

    after = context.get(
        f"/api/v1/recovery/{event_id}",
        headers=authorized_headers(),
    )
    assert after.status_code == 200

    assert before.json() == after.json()
    assert after.json()["status"] == "HOLD"
