"""Administrator-only notification retry API tests."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

import app.db.database as database
from app.main import app


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "true")
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "false")
    monkeypatch.setenv("ELDERBERRY_NOTIFICATION_WORKER_ENABLED", "false")

    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "notification_retry_api.db",
    )
    database.init_db()

    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_API_KEY",
        "test-admin-key",
    )
    monkeypatch.delenv(
        "ELDERBERRY_DIAGNOSIS_API_KEY",
        raising=False,
    )

    with TestClient(app) as test_client:
        yield test_client


def create_notification(status="FAILED", attempts=1):
    event_id = str(uuid4())

    with database.get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_events
            (
                event_id, failure_type, source,
                detected_at, description, status, reason
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                "SITE_OUTAGE",
                "pytest-retry-api",
                datetime.now(timezone.utc).isoformat(),
                "Retry API test",
                "HOLD",
                "Test reason",
            ),
        )

        cursor = connection.execute(
            """
            INSERT INTO recovery_notifications
            (
                event_id, notification_type, message,
                delivery_status, attempt_count, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                "RECOVERY_HOLD",
                "Retry API test",
                status,
                attempts,
                datetime.now(timezone.utc).isoformat(),
            ),
        )

        return cursor.lastrowid


def get_status(notification_id):
    with database.get_connection() as connection:
        row = connection.execute(
            """
            SELECT delivery_status, attempt_count
            FROM recovery_notifications
            WHERE id = ?
            """,
            (notification_id,),
        ).fetchone()

    return dict(row)


def retry(client, notification_id, authenticated=True):
    headers = (
        {"X-Admin-Api-Key": "test-admin-key"}
        if authenticated else {}
    )
    return client.post(
        f"/api/v1/notifications/{notification_id}/retry",
        headers=headers,
    )


def test_successful_retry(client):
    notification_id = create_notification()

    response = retry(client, notification_id)

    assert response.status_code == 200
    assert response.json()["retry_queued"] is True
    assert response.json()["delivery_status"] == "PENDING"
    assert get_status(notification_id) == {
        "delivery_status": "PENDING",
        "attempt_count": 1,
    }


def test_notification_not_found(client):
    response = retry(client, 999999)
    assert response.status_code == 404


def test_pending_notification_cannot_retry(client):
    notification_id = create_notification(status="PENDING")

    response = retry(client, notification_id)

    assert response.status_code == 409
    assert get_status(notification_id)["delivery_status"] == "PENDING"


def test_retry_limit_reached(client):
    notification_id = create_notification(attempts=3)

    response = retry(client, notification_id)

    assert response.status_code == 409
    assert get_status(notification_id)["attempt_count"] == 3


def test_retry_requires_admin_key(client):
    notification_id = create_notification()

    response = retry(client, notification_id, authenticated=False)

    assert response.status_code == 401
    assert get_status(notification_id)["delivery_status"] == "FAILED"


def test_retry_requires_admin_configuration(client, monkeypatch):
    notification_id = create_notification()

    monkeypatch.delenv(
        "ELDERBERRY_ADMIN_API_KEY",
        raising=False,
    )

    response = retry(client, notification_id)

    assert response.status_code == 503
    assert get_status(notification_id)["delivery_status"] == "FAILED"
