"""Tests for incident lifecycle fields in recovery queries."""

from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from app.db import database
from app.db.database import init_db
from app.db.incident_repository import close_incident_guarded, get_incident_lifecycle_history
from app.main import app
from app.models.incident import IncidentCloseRequest


ADMIN_KEY = "test-recovery-query-admin-key"
DIAGNOSIS_KEY = "test-recovery-query-diagnosis-key"


@pytest.fixture
def query_context(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_API_KEY", ADMIN_KEY)
    monkeypatch.setenv("ELDERBERRY_DIAGNOSIS_API_KEY", DIAGNOSIS_KEY)
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "false")

    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "incident_query.db",
    )

    init_db()

    with TestClient(app, headers={"X-Admin-API-Key": ADMIN_KEY}) as client:
        yield client


def create_event(incident_id=None):
    event_id = str(uuid4())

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
                "Incident query test",
                "HOLD",
                "Safety gate denied",
            ),
        )

    return event_id


def get_detail(client, event_id):
    response = client.get(
        f"/api/v1/recovery/{event_id}"
    )
    assert response.status_code == 200
    return response.json()


def test_open_incident_fields(query_context):
    client = query_context
    incident_id = f"inc-{uuid4()}"
    event_id = create_event(incident_id)

    result = get_detail(client, event_id)

    assert result["incident_id"] == incident_id
    assert result["status"] == "HOLD"
    assert result["incident_status"] == "OPEN"
    assert result["closed_at"] is None
    assert result["closed_by"] is None
    assert result["close_reason"] is None


def test_closed_incident_fields(query_context):
    client = query_context
    incident_id = f"inc-{uuid4()}"
    event_id = create_event(incident_id)

    close_incident_guarded(
        incident_id,
        IncidentCloseRequest(
            actor="test-admin",
            reason="Reviewed and closed",
        ),
    )

    result = get_detail(client, event_id)

    assert result["incident_id"] == incident_id
    assert result["status"] == "HOLD"
    assert result["incident_status"] == "CLOSED"
    assert result["closed_at"] is not None
    assert result["closed_by"] == "test-admin"
    assert result["close_reason"] == "Reviewed and closed"


def test_legacy_event_without_incident_id(query_context):
    client = query_context
    event_id = create_event()

    result = get_detail(client, event_id)

    assert result["incident_id"] is None
    assert result["status"] == "HOLD"
    assert result["incident_status"] == "OPEN"
    assert result["closed_at"] is None


def test_list_and_detail_incident_fields_match(query_context):
    client = query_context
    incident_id = f"inc-{uuid4()}"
    event_id = create_event(incident_id)

    detail = get_detail(client, event_id)

    response = client.get(
        "/api/v1/recovery/events",
        params={"limit": 50},
    )

    assert response.status_code == 200

    matches = [
        row
        for row in response.json()
        if row["event_id"] == event_id
    ]

    assert len(matches) == 1

    listed = matches[0]

    for field in (
        "incident_id",
        "incident_status",
        "closed_at",
        "closed_by",
        "close_reason",
        "status",
    ):
        assert listed[field] == detail[field]



def test_open_incident_has_no_lifecycle_history(query_context):
    incident_id = f"inc-{uuid4()}"
    create_event(incident_id)

    history = get_incident_lifecycle_history(incident_id)

    assert history == []


def test_closed_incident_lifecycle_history(query_context):
    client = query_context
    incident_id = f"inc-{uuid4()}"
    event_id = create_event(incident_id)

    close_incident_guarded(
        incident_id,
        IncidentCloseRequest(
            actor="test-admin",
            reason="Reviewed and closed",
        ),
    )

    history = get_incident_lifecycle_history(incident_id)

    assert history is not None
    assert len(history) == 1

    entry = history[0]

    assert entry["event_id"] == event_id
    assert entry["from_status"] == "OPEN"
    assert entry["to_status"] == "CLOSED"
    assert entry["actor"] == "test-admin"
    assert entry["reason"] == "Reviewed and closed"
    assert entry["created_at"]

    detail = get_detail(client, event_id)

    assert detail["status"] == "HOLD"
    assert detail["incident_status"] == "CLOSED"


def test_unknown_incident_lifecycle_history(query_context):
    incident_id = f"unknown-{uuid4()}"

    history = get_incident_lifecycle_history(incident_id)

    assert history is None
