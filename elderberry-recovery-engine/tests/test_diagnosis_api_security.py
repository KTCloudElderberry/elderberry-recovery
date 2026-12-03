"""API-level security tests for diagnosis ingestion."""

from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from app.db import database
from app.db.database import init_db
from app.main import app


@pytest.fixture
def security_client(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "diagnosis_security.db",
    )
    monkeypatch.setenv(
        "ELDERBERRY_DIAGNOSIS_API_KEY",
        "valid-security-test-key",
    )
    init_db()

    with TestClient(app) as client:
        yield client


def payload():
    return {
        "event_id": f"evt-{uuid4()}",
        "incident_id": f"inc-{uuid4()}",
        "failure_type": "AWS_SITE_FAILURE",
        "source": "diagnosis-engine",
        "detected_at": "2026-11-20T14:00:00+09:00",
        "description": "Security test",
    }


def assert_no_events_saved():
    with database.get_connection() as connection:
        recovery_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_events"
        ).fetchone()[0]

        diagnosis_count = connection.execute(
            "SELECT COUNT(*) FROM diagnosis_event_history"
        ).fetchone()[0]

    assert recovery_count == 0
    assert diagnosis_count == 0


def test_missing_api_key_rejected(security_client):
    response = security_client.post(
        "/api/v1/diagnosis/events",
        json=payload(),
    )

    assert response.status_code == 401
    assert_no_events_saved()


def test_invalid_api_key_rejected(security_client):
    response = security_client.post(
        "/api/v1/diagnosis/events",
        json=payload(),
        headers={
            "X-Diagnosis-API-Key": "invalid-key",
        },
    )

    assert response.status_code == 401
    assert_no_events_saved()


def test_unconfigured_api_key_rejected(
    security_client, monkeypatch
):
    monkeypatch.delenv(
        "ELDERBERRY_DIAGNOSIS_API_KEY",
        raising=False,
    )

    response = security_client.post(
        "/api/v1/diagnosis/events",
        json=payload(),
        headers={
            "X-Diagnosis-API-Key": "some-key",
        },
    )

    assert response.status_code == 503
    assert_no_events_saved()


def test_valid_api_key_accepts_event(security_client):
    response = security_client.post(
        "/api/v1/diagnosis/events",
        json=payload(),
        headers={
            "X-Diagnosis-API-Key": "valid-security-test-key",
        },
    )

    assert response.status_code == 200
    assert response.json()["duplicate"] is False
    assert response.json()["event"]["status"] == "HOLD"

    with database.get_connection() as connection:
        recovery_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_events"
        ).fetchone()[0]

        diagnosis_count = connection.execute(
            "SELECT COUNT(*) FROM diagnosis_event_history"
        ).fetchone()[0]

    assert recovery_count == 1
    assert diagnosis_count == 1
