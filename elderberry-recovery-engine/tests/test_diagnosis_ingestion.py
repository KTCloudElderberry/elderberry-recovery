"""Integration tests for diagnosis-engine event ingestion."""

from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from app.db import database
from app.db.database import init_db
from app.main import app


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "diagnosis_ingestion.db",
    )
    monkeypatch.setenv(
        "ELDERBERRY_DIAGNOSIS_API_KEY",
        "diagnosis-test-key",
    )
    init_db()
    with TestClient(app) as test_client:
        test_client.headers.update({
            "X-Diagnosis-API-Key": "diagnosis-test-key",
        })
        yield test_client


def make_payload(**overrides):
    payload = {
        "event_id": f"evt-{uuid4()}",
        "incident_id": f"inc-{uuid4()}",
        "failure_type": "AWS_SITE_FAILURE",
        "source": "diagnosis-engine",
        "detected_at": "2026-11-20T14:00:00+09:00",
        "description": "AWS site failure",
        "mode": "MANUAL",
        "diagnosis_result": {
            "rule": "domain_fail_and_alb_fail",
            "alerts": ["AWSOriginDown"],
        },
        "evidence": {
            "service_domain_probe_success": 0,
            "aws_alb_probe_success": 0,
            "aws_metrics_absent": True,
        },
        "replication_lag_seconds": 12,
        "ready_pods": 2,
        "desired_pods": 2,
        "context": {
            "failed_env": "aws",
            "standby_env": "onprem",
        },
    }
    payload.update(overrides)
    return payload


def test_new_incident_is_held(client):
    response = client.post(
        "/api/v1/diagnosis/events",
        json=make_payload(),
    )

    assert response.status_code == 200
    result = response.json()
    assert result["duplicate"] is False
    assert result["event"]["status"] == "HOLD"
    assert result["event"]["failure_type"] == "SITE_OUTAGE"


def test_duplicate_incident_reuses_existing_event(client):
    payload = make_payload()

    first = client.post(
        "/api/v1/diagnosis/events",
        json=payload,
    )
    assert first.status_code == 200
    assert first.json()["duplicate"] is False

    followup_payload = {
        **payload,
        "event_id": f"evt-{uuid4()}",
    }

    followup = client.post(
        "/api/v1/diagnosis/events",
        json=followup_payload,
    )

    assert followup.status_code == 200
    assert followup.json()["duplicate"] is False
    assert (
        followup.json()["event"]["event_id"]
        == first.json()["event"]["event_id"]
    )

    repeated = client.post(
        "/api/v1/diagnosis/events",
        json=followup_payload,
    )

    assert repeated.status_code == 200
    assert repeated.json()["duplicate"] is True
    assert (
        repeated.json()["event"]["event_id"]
        == first.json()["event"]["event_id"]
    )

    with database.get_connection() as connection:
        recovery_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_events"
        ).fetchone()[0]

        history_rows = connection.execute(
            """
            SELECT external_event_id, recovery_event_id
            FROM diagnosis_event_history
            ORDER BY id
            """
        ).fetchall()

        audit_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs"
        ).fetchone()[0]

    assert recovery_count == 1
    assert len(history_rows) == 2
    assert {
        row["external_event_id"] for row in history_rows
    } == {
        payload["event_id"],
        followup_payload["event_id"],
    }
    assert all(
        row["recovery_event_id"]
        == first.json()["event"]["event_id"]
        for row in history_rows
    )
    assert audit_count == 3



def test_conflicting_failure_type_returns_409(client):
    payload = make_payload()

    first = client.post(
        "/api/v1/diagnosis/events",
        json=payload,
    )
    assert first.status_code == 200

    conflict = client.post(
        "/api/v1/diagnosis/events",
        json={
            **payload,
            "event_id": f"evt-{uuid4()}",
            "failure_type": "RECOVERY_UNAVAILABLE",
        },
    )

    assert conflict.status_code == 409


def test_different_incidents_create_separate_events(client):
    first = client.post(
        "/api/v1/diagnosis/events",
        json=make_payload(),
    )
    second = client.post(
        "/api/v1/diagnosis/events",
        json=make_payload(),
    )

    assert first.status_code == 200
    assert second.status_code == 200
    assert (
        first.json()["event"]["event_id"]
        != second.json()["event"]["event_id"]
    )


@pytest.mark.parametrize(
    "invalid_fields",
    [
        {"incident_id": ""},
        {"failure_type": "UNKNOWN_FAILURE"},
        {"ready_pods": -1},
        {"replication_lag_seconds": -1},
        {"mode": "UNAUTHORIZED"},
    ],
)
def test_invalid_diagnosis_payload_returns_422(
    client,
    invalid_fields,
):
    response = client.post(
        "/api/v1/diagnosis/events",
        json=make_payload(**invalid_fields),
    )

    assert response.status_code == 422

    with database.get_connection() as connection:
        count = connection.execute(
            "SELECT COUNT(*) FROM recovery_events"
        ).fetchone()[0]

    assert count == 0


def test_integrity_error_preserves_followup_diagnosis_history(
    client, monkeypatch
):
    import sqlite3

    from app.api import diagnosis as diagnosis_api
    from app.db.recovery_query_repository import (
        save_followup_diagnosis_event,
    )

    payload = make_payload()

    first = client.post(
        "/api/v1/diagnosis/events",
        json=payload,
    )

    assert first.status_code == 200

    followup_payload = {
        **payload,
        "event_id": f"evt-{uuid4()}",
    }

    calls = []

    def followup_with_race(*args, **kwargs):
        calls.append(1)

        if len(calls) == 1:
            return "not_found", None

        return save_followup_diagnosis_event(
            *args, **kwargs
        )

    def simulate_integrity_error(*args, **kwargs):
        raise sqlite3.IntegrityError(
            "UNIQUE constraint failed: recovery_events.incident_id"
        )

    with monkeypatch.context() as patch_context:
        patch_context.setattr(
            diagnosis_api,
            "save_followup_diagnosis_event",
            followup_with_race,
        )
        patch_context.setattr(
            diagnosis_api,
            "save_recovery_guarded",
            simulate_integrity_error,
        )

        followup = client.post(
            "/api/v1/diagnosis/events",
            json=followup_payload,
        )

    assert followup.status_code == 200
    assert followup.json()["duplicate"] is False
    assert len(calls) == 2

    assert (
        followup.json()["event"]["event_id"]
        == first.json()["event"]["event_id"]
    )

    repeated = client.post(
        "/api/v1/diagnosis/events",
        json=followup_payload,
    )

    assert repeated.status_code == 200
    assert repeated.json()["duplicate"] is True

    with database.get_connection() as connection:
        recovery_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_events"
        ).fetchone()[0]

        history = connection.execute(
            """
            SELECT external_event_id, recovery_event_id
            FROM diagnosis_event_history
            WHERE incident_id = ?
            """,
            (payload["incident_id"],),
        ).fetchall()

        audit_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs"
        ).fetchone()[0]

        integrity = connection.execute(
            "PRAGMA integrity_check"
        ).fetchone()[0]

    assert recovery_count == 1
    assert len(history) == 2
    assert audit_count == 3
    assert integrity == "ok"

    assert {
        row["external_event_id"] for row in history
    } == {
        payload["event_id"],
        followup_payload["event_id"],
    }

    assert all(
        row["recovery_event_id"]
        == first.json()["event"]["event_id"]
        for row in history
    )



def test_resolved_http_lifecycle(client):
    payload = make_payload()

    first = client.post(
        "/api/v1/diagnosis/events",
        json=payload,
    )

    assert first.status_code == 200

    event_id = first.json()["event"]["event_id"]

    resolved = {
        **payload,
        "event_id": f"evt-{uuid4()}",
        "status": "resolved",
        "resolved_at": "2026-11-20T14:10:00+09:00",
    }

    with database.get_connection() as conn:
        notifications_before = conn.execute(
            "SELECT COUNT(*) FROM recovery_notifications"
        ).fetchone()[0]

    response = client.post(
        "/api/v1/diagnosis/events",
        json=resolved,
    )

    assert response.status_code == 200
    assert response.json()["accepted"] is True
    assert response.json()["duplicate"] is False
    assert response.json()["event"]["status"] == "HOLD"
    assert response.json()["event"]["event_id"] == event_id

    repeated = client.post(
        "/api/v1/diagnosis/events",
        json=resolved,
    )

    assert repeated.status_code == 200
    assert repeated.json()["duplicate"] is True

    conflict = client.post(
        "/api/v1/diagnosis/events",
        json={
            **resolved,
            "resolved_at": "2026-11-20T14:11:00+09:00",
        },
    )

    assert conflict.status_code == 409

    with database.get_connection() as conn:
        event = conn.execute(
            """
            SELECT * FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

        assert event["status"] == "HOLD"
        assert event["incident_status"] == "OPEN"
        assert event["closed_at"] is None
        assert event["closed_by"] is None

        audit = conn.execute(
            """
            SELECT COUNT(*)
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()[0]

        assert audit == 0

        history = conn.execute(
            """
            SELECT COUNT(*)
            FROM diagnosis_event_history
            WHERE recovery_event_id = ?
              AND status = 'resolved'
            """,
            (event_id,),
        ).fetchone()[0]

        assert history == 1

        notifications_after = conn.execute(
            "SELECT COUNT(*) FROM recovery_notifications"
        ).fetchone()[0]

        assert notifications_before == notifications_after


def test_resolved_unknown_incident_http(client):
    payload = make_payload(
        status="resolved",
        resolved_at="2026-11-20T14:10:00+09:00",
    )

    response = client.post(
        "/api/v1/diagnosis/events",
        json=payload,
    )

    assert response.status_code == 409

    with database.get_connection() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM recovery_events"
        ).fetchone()[0] == 0
