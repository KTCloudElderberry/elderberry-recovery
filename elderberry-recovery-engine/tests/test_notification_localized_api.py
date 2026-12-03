"""Korean notification API response tests."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

import app.db.database as database
from app.main import app


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "localized_notifications.db",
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


def create_notification(status, error=None):
    event_id = str(uuid4())
    now = datetime.now(timezone.utc).isoformat()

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
                "pytest-localization",
                now,
                "Localization test",
                "HOLD",
                "Recovery site unavailable",
            ),
        )

        connection.execute(
            """
            INSERT INTO recovery_notifications
            (
                event_id, notification_type, message,
                delivery_status, attempt_count,
                created_at, last_error
            )
            VALUES (?, ?, ?, ?, 0, ?, ?)
            """,
            (
                event_id,
                "RECOVERY_HOLD",
                "Recovery site unavailable",
                status,
                now,
                error,
            ),
        )


@pytest.mark.parametrize(
    "status,expected",
    [
        ("PENDING", "전송 대기"),
        ("SENDING", "전송 중"),
        ("SENT", "전송 완료"),
        ("FAILED", "전송 실패"),
    ],
)
def test_korean_delivery_status(client, status, expected):
    create_notification(status)

    response = client.get(
        "/api/v1/notifications",
        headers={"X-Admin-Api-Key": "test-admin-key"},
    )

    assert response.status_code == 200
    notification = response.json()[0]

    assert notification["delivery_status"] == status
    assert notification["delivery_status_ko"] == expected
    assert notification["message_ko"] == (
        "복구 사이트를 사용할 수 없습니다."
    )
    assert notification["last_error"] is None
    assert notification["last_error_ko"] is None


def test_known_error_localized(client):
    error = "Discord webhook request timed out"
    create_notification("FAILED", error)

    response = client.get(
        "/api/v1/notifications",
        headers={"X-Admin-Api-Key": "test-admin-key"},
    )

    assert response.status_code == 200
    notification = response.json()[0]

    assert notification["last_error"] == error
    assert notification["last_error_ko"] == (
        "Discord 알림 전송 중 응답 시간이 초과되었습니다."
    )


def test_unknown_error_preserves_original(client):
    error = "Unexpected delivery error"
    create_notification("FAILED", error)

    response = client.get(
        "/api/v1/notifications",
        headers={"X-Admin-Api-Key": "test-admin-key"},
    )

    assert response.status_code == 200
    notification = response.json()[0]

    assert notification["last_error"] == error
    assert notification["last_error_ko"] == error


def test_localized_notifications_require_admin(client):
    create_notification("FAILED")

    response = client.get("/api/v1/notifications")

    assert response.status_code == 401
