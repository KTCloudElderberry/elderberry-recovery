"""SQLite outbox and dispatcher integration tests."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest

import app.db.database as database
from app.db.notification_outbox import insert_recovery_alert
from app.db.notification_repository import (
    claim_pending_notification,
    retry_failed_notification,
)
from app.models.recovery import RecoveryStatus
from app.services import notification_dispatcher as dispatcher
from app.services.discord_webhook import DiscordDeliveryError


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    db_path = tmp_path / "notification_integration.db"
    monkeypatch.setattr(database, "DB_PATH", db_path)
    database.init_db()
    return db_path


def create_notification(status=RecoveryStatus.HOLD):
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
                "pytest-notification",
                datetime.now(timezone.utc).isoformat(),
                "Notification integration test",
                status.value,
                "Test reason",
            ),
        )

        inserted = insert_recovery_alert(
            connection,
            event_id,
            status,
            "Test notification",
        )

    assert inserted is True
    return event_id


def get_notification(event_id):
    with database.get_connection() as connection:
        return connection.execute(
            """
            SELECT *
            FROM recovery_notifications
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()


def test_successful_delivery(isolated_db, monkeypatch):
    event_id = create_notification()
    calls = []

    def fake_send(notification):
        calls.append(notification["event_id"])

    monkeypatch.setattr(
        dispatcher, "send_discord_notification", fake_send
    )

    assert dispatcher.dispatch_one_notification() == "SENT"

    row = get_notification(event_id)
    assert row["delivery_status"] == "SENT"
    assert row["attempt_count"] == 1
    assert row["sent_at"] is not None
    assert calls == [event_id]


def test_failed_delivery(isolated_db, monkeypatch):
    event_id = create_notification()

    def fake_send(notification):
        raise DiscordDeliveryError("Simulated delivery failure")

    monkeypatch.setattr(
        dispatcher, "send_discord_notification", fake_send
    )

    assert dispatcher.dispatch_one_notification() == "FAILED"

    row = get_notification(event_id)
    assert row["delivery_status"] == "FAILED"
    assert row["attempt_count"] == 1


def test_manual_retry(isolated_db, monkeypatch):
    event_id = create_notification()

    def fake_send(notification):
        raise DiscordDeliveryError("Simulated failure")

    monkeypatch.setattr(
        dispatcher, "send_discord_notification", fake_send
    )

    assert dispatcher.dispatch_one_notification() == "FAILED"

    row = get_notification(event_id)
    assert retry_failed_notification(row["id"]) is True

    retried = get_notification(event_id)
    assert retried["delivery_status"] == "PENDING"
    assert retried["attempt_count"] == 1


def test_duplicate_event_notification(isolated_db):
    event_id = create_notification()

    with database.get_connection() as connection:
        inserted = insert_recovery_alert(
            connection,
            event_id,
            RecoveryStatus.HOLD,
            "Duplicate notification",
        )

        count = connection.execute(
            """
            SELECT COUNT(*)
            FROM recovery_notifications
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()[0]

    assert inserted is False
    assert count == 1


def test_sending_not_reclaimed(isolated_db):
    event_id = create_notification()

    claimed = claim_pending_notification()
    assert claimed is not None
    assert claimed["event_id"] == event_id

    row = get_notification(event_id)
    assert row["delivery_status"] == "SENDING"

    assert claim_pending_notification() is None


def test_empty_outbox(isolated_db):
    assert dispatcher.dispatch_one_notification() == "EMPTY"


@pytest.mark.parametrize(
    "attempt_count, expected_claim",
    [
        (0, True),
        (2, True),
        (3, False),
        (4, False),
    ],
)
def test_claim_respects_max_attempt_count(
    isolated_db, attempt_count, expected_claim
):
    event_id = create_notification()

    with database.get_connection() as connection:
        connection.execute(
            """
            UPDATE recovery_notifications
            SET attempt_count = ?
            WHERE event_id = ?
              AND delivery_status = 'PENDING'
            """,
            (attempt_count, event_id),
        )

    claimed = claim_pending_notification()

    assert (claimed is not None) is expected_claim

    if expected_claim:
        assert claimed["event_id"] == event_id
        assert claimed["attempt_count"] == attempt_count

    row = get_notification(event_id)
    assert row["attempt_count"] == attempt_count
    assert row["delivery_status"] == (
        "SENDING" if expected_claim else "PENDING"
    )
