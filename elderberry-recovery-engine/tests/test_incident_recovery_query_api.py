"""Incident metadata contract tests for recovery query APIs."""

from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from app.db import database
from app.db.database import init_db
from app.main import app


ADMIN_KEY = "test-recovery-query-admin-key"
DIAGNOSIS_KEY = "test-recovery-query-diagnosis-key"


@pytest.fixture
def environment(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_API_KEY", ADMIN_KEY)
    monkeypatch.setenv("ELDERBERRY_DIAGNOSIS_API_KEY", DIAGNOSIS_KEY)
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "false")

    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "incident_query_api_test.db",
    )
    init_db()
    return TestClient(app, headers={"X-Admin-API-Key": ADMIN_KEY})


def create_event(
    incident_id=None,
    incident_status="OPEN",
    status="HOLD",
    closed=False,
):
    event_id = str(uuid4())
    closed_at = "2026-11-20T15:30:00+09:00" if closed else None
    closed_by = "admin" if closed else None
    close_reason = "Verified closure" if closed else None

    with database.get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_events
            (event_id, incident_id, failure_type, source,
             detected_at, description, status, reason,
             incident_status, closed_at, closed_by, close_reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                incident_id,
                "SITE_OUTAGE",
                "test",
                "2026-11-20T15:00:00+09:00",
                "Incident query API test",
                status,
                "Mock safety evidence unavailable",
                incident_status,
                closed_at,
                closed_by,
                close_reason,
            ),
        )

    return event_id


def test_open_hold_incident_list_and_detail(environment):
    incident_id = f"inc-{uuid4()}"
    event_id = create_event(incident_id=incident_id)

    response = environment.get("/api/v1/recovery/events")
    assert response.status_code == 200

    events = response.json()
    item = next(e for e in events if e["event_id"] == event_id)

    assert item["incident_id"] == incident_id
    assert item["incident_status"] == "OPEN"
    assert item["status"] == "HOLD"
    assert item["closed_at"] is None

    detail = environment.get(f"/api/v1/recovery/{event_id}")
    assert detail.status_code == 200
    assert detail.json()["incident_id"] == incident_id
    assert detail.json()["incident_status"] == "OPEN"


def test_closed_incident_metadata(environment):
    incident_id = f"inc-{uuid4()}"
    event_id = create_event(
        incident_id=incident_id,
        incident_status="CLOSED",
        closed=True,
    )

    response = environment.get(f"/api/v1/recovery/{event_id}")
    assert response.status_code == 200

    item = response.json()
    assert item["incident_status"] == "CLOSED"
    assert item["closed_by"] == "admin"
    assert item["close_reason"] == "Verified closure"
    assert item["closed_at"] is not None


def test_legacy_event_without_incident(environment):
    event_id = create_event()

    response = environment.get(f"/api/v1/recovery/{event_id}")
    assert response.status_code == 200

    item = response.json()
    assert item["incident_id"] is None
    assert item["incident_status"] == "OPEN"
    assert item["closed_at"] is None


def test_read_only_queries_do_not_change_state(environment):
    incident_id = f"inc-{uuid4()}"
    event_id = create_event(incident_id=incident_id)

    for _ in range(3):
        assert environment.get("/api/v1/recovery/events").status_code == 200
        assert environment.get(
            f"/api/v1/recovery/{event_id}"
        ).status_code == 200

    with database.get_connection() as connection:
        row = connection.execute(
            """
            SELECT status, incident_status
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

        reevaluation_count = connection.execute(
            "SELECT COUNT(*) FROM incident_reevaluation_logs"
        ).fetchone()[0]

    assert row["status"] == "HOLD"
    assert row["incident_status"] == "OPEN"
    assert reevaluation_count == 0
