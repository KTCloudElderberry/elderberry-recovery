"""Regression tests for admin-only incident diagnosis history."""

import sqlite3

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.db import database
from app.db.database import init_db, get_connection


@pytest.fixture
def environment(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "diagnoses_test.db",
    )
    monkeypatch.setenv(
        "ELDERBERRY_DIAGNOSIS_API_KEY",
        "test-diagnosis-key",
    )
    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_API_KEY",
        "test-admin-key",
    )
    init_db()
    return TestClient(app)


def diagnosis_payload(event_id, detected_at):
    return {
        "event_id": event_id,
        "incident_id": "diagnoses-test-incident",
        "failure_type": "SITE_OUTAGE",
        "source": "diagnosis-engine",
        "detected_at": detected_at,
        "description": "AWS site outage",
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


def create_diagnoses(client):
    headers = {"X-Diagnosis-API-Key": "test-diagnosis-key"}

    first = client.post(
        "/api/v1/diagnosis/events",
        json=diagnosis_payload(
            "diagnoses-event-1",
            "2026-11-20T17:30:00+09:00",
        ),
        headers=headers,
    )
    assert first.status_code == 200, first.text

    second = client.post(
        "/api/v1/diagnosis/events",
        json=diagnosis_payload(
            "diagnoses-event-2",
            "2026-11-20T17:31:00+09:00",
        ),
        headers=headers,
    )
    assert second.status_code == 200, second.text


def history_url():
    return "/api/v1/incidents/diagnoses-test-incident/diagnoses"


def admin_headers():
    return {"X-Admin-API-Key": "test-admin-key"}


def test_history_requires_admin_key(environment):
    create_diagnoses(environment)

    response = environment.get(history_url())

    assert response.status_code == 401


def test_history_rejects_wrong_admin_key(environment):
    create_diagnoses(environment)

    response = environment.get(
        history_url(),
        headers={"X-Admin-API-Key": "wrong-key"},
    )

    assert response.status_code == 401


def test_history_requires_admin_configuration(
    environment,
    monkeypatch,
):
    create_diagnoses(environment)
    monkeypatch.delenv("ELDERBERRY_ADMIN_API_KEY")

    response = environment.get(
        history_url(),
        headers=admin_headers(),
    )

    assert response.status_code == 503


def test_unknown_incident_returns_404(environment):
    response = environment.get(
        "/api/v1/incidents/unknown-incident/diagnoses",
        headers=admin_headers(),
    )

    assert response.status_code == 404


def test_history_returns_ordered_diagnoses(environment):
    create_diagnoses(environment)

    response = environment.get(
        history_url(),
        headers=admin_headers(),
    )

    assert response.status_code == 200, response.text

    body = response.json()
    assert body["incident_id"] == "diagnoses-test-incident"
    assert body["count"] == 2

    diagnoses = body["diagnoses"]

    assert [
        item["external_event_id"] for item in diagnoses
    ] == [
        "diagnoses-event-1",
        "diagnoses-event-2",
    ]

    for item in diagnoses:
        assert item["diagnosis_result"]["rule"] == (
            "domain_fail_and_alb_fail"
        )
        assert item["diagnosis_result"]["alerts"] == [
            "AWSOriginDown"
        ]
        assert item["evidence"]["aws_metrics_absent"] is True
        assert item["replication_lag_seconds"] == 12
        assert item["ready_pods"] == 2
        assert item["desired_pods"] == 2
        assert item["context"]["failed_env"] == "aws"
        assert item["context"]["standby_env"] == "onprem"


def test_history_query_does_not_change_recovery(environment):
    create_diagnoses(environment)

    with get_connection() as connection:
        before = connection.execute(
            """
            SELECT status, incident_status
            FROM recovery_events
            WHERE incident_id = ?
            """,
            ("diagnoses-test-incident",),
        ).fetchone()

        count_before = connection.execute(
            "SELECT COUNT(*) FROM diagnosis_event_history"
        ).fetchone()[0]

    response = environment.get(
        history_url(),
        headers=admin_headers(),
    )

    assert response.status_code == 200

    with get_connection() as connection:
        after = connection.execute(
            """
            SELECT status, incident_status
            FROM recovery_events
            WHERE incident_id = ?
            """,
            ("diagnoses-test-incident",),
        ).fetchone()

        count_after = connection.execute(
            "SELECT COUNT(*) FROM diagnosis_event_history"
        ).fetchone()[0]

        locks = connection.execute(
            "SELECT COUNT(*) FROM recovery_execution_locks"
        ).fetchone()[0]

    assert tuple(before) == tuple(after)
    assert after["status"] == "HOLD"
    assert after["incident_status"] == "OPEN"
    assert count_before == count_after == 2
    assert locks == 0
