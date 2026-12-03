"""Tests for internal recovery execution reservation."""

from contextlib import closing
from datetime import datetime, timezone

import pytest

from app.db import database
from app.db.recovery_reservation_repository import (
    ReservationStatus,
    reserve_recovery_execution,
)
from app.db.repository import transition_recovery_guarded
from app.models.events import FailureType
from app.models.recovery import RecoveryStatus


EVENT_ID = "reservation-event-001"
INCIDENT_ID = "reservation-incident-001"


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    db_path = tmp_path / "reservation-test.db"

    monkeypatch.setattr(
        database,
        "DB_PATH",
        str(db_path),
    )

    assert not db_path.exists()

    database.init_db()

    assert db_path.is_file()

    return db_path


def seed_event(
    event_id=EVENT_ID,
    incident_id=INCIDENT_ID,
    failure_type=FailureType.SITE_OUTAGE,
    status=RecoveryStatus.VALIDATING,
    incident_status="OPEN",
):
    with closing(database.get_connection()) as connection:
        with connection:
            connection.execute(
                """
                INSERT INTO recovery_events
                    (event_id, incident_id, failure_type,
                     source, detected_at, description,
                     status, reason, incident_status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    incident_id,
                    failure_type.value,
                    "reservation-unit-test",
                    datetime.now(timezone.utc).isoformat(),
                    "Synthetic recovery event",
                    status.value,
                    "Synthetic validation",
                    incident_status,
                ),
            )


def snapshot():
    with closing(database.get_connection()) as connection:
        return {
            table: [
                tuple(row)
                for row in connection.execute(
                    f"SELECT * FROM {table} ORDER BY rowid"
                ).fetchall()
            ]
            for table in (
                "recovery_events",
                "recovery_execution_locks",
                "recovery_audit_logs",
                "recovery_notifications",
            )
        }


def assert_blocked_without_changes(
    event_id=EVENT_ID,
    incident_id=INCIDENT_ID,
):
    before = snapshot()

    result = reserve_recovery_execution(
        event_id,
        incident_id,
    )

    assert result.status == ReservationStatus.BLOCKED
    assert snapshot() == before

    return result


def test_valid_event_is_reserved(isolated_db):
    seed_event()

    result = reserve_recovery_execution(
        EVENT_ID,
        INCIDENT_ID,
    )

    assert result.status == ReservationStatus.RESERVED
    assert result.event_id == EVENT_ID


def test_lock_ownership_is_persisted(isolated_db):
    seed_event()

    reserve_recovery_execution(EVENT_ID, INCIDENT_ID)

    with closing(database.get_connection()) as connection:
        rows = connection.execute(
            """
            SELECT lock_name, event_id, acquired_at
            FROM recovery_execution_locks
            """
        ).fetchall()

    assert len(rows) == 1
    assert rows[0]["lock_name"] == "GLOBAL_RECOVERY"
    assert rows[0]["event_id"] == EVENT_ID

    timestamp = datetime.fromisoformat(
        rows[0]["acquired_at"]
    )

    assert timestamp.utcoffset() is not None


def test_reservation_audit_is_persisted(isolated_db):
    seed_event()

    reserve_recovery_execution(EVENT_ID, INCIDENT_ID)

    with closing(database.get_connection()) as connection:
        rows = connection.execute(
            """
            SELECT event_id, from_status, to_status,
                   reason, created_at
            FROM recovery_audit_logs
            """
        ).fetchall()

    assert len(rows) == 1
    assert rows[0]["event_id"] == EVENT_ID
    assert rows[0]["from_status"] == "VALIDATING"
    assert rows[0]["to_status"] == "VALIDATING"
    assert rows[0]["reason"] == (
        "Execution reserved; authorization pending"
    )


def test_reservation_preserves_event_state(isolated_db):
    seed_event()

    before = snapshot()

    reserve_recovery_execution(EVENT_ID, INCIDENT_ID)

    after = snapshot()

    assert after["recovery_events"] == (
        before["recovery_events"]
    )

    assert after["recovery_notifications"] == (
        before["recovery_notifications"]
    )


def test_missing_event_is_blocked(isolated_db):
    assert_blocked_without_changes()


def test_incident_mismatch_is_blocked(isolated_db):
    seed_event()

    assert_blocked_without_changes(
        incident_id="different-incident",
    )


def test_closed_incident_is_blocked(isolated_db):
    seed_event(incident_status="CLOSED")

    assert_blocked_without_changes()


def test_unsupported_failure_type_is_blocked(isolated_db):
    seed_event(
        failure_type=FailureType.RECOVERY_UNAVAILABLE,
    )

    assert_blocked_without_changes()


@pytest.mark.parametrize(
    "status",
    [
        status
        for status in RecoveryStatus
        if status != RecoveryStatus.VALIDATING
    ],
)
def test_non_validating_state_is_blocked(
    isolated_db,
    status,
):
    seed_event(status=status)

    assert_blocked_without_changes()


@pytest.mark.parametrize(
    "invalid",
    [None, 1, "", "   ", "x" * 129],
)
def test_invalid_event_identifier(
    isolated_db,
    invalid,
):
    seed_event()

    before = snapshot()

    with pytest.raises(ValueError):
        reserve_recovery_execution(
            invalid,
            INCIDENT_ID,
        )

    assert snapshot() == before


@pytest.mark.parametrize(
    "invalid",
    [None, 1, "", "   ", "x" * 129],
)
def test_invalid_incident_identifier(
    isolated_db,
    invalid,
):
    seed_event()

    before = snapshot()

    with pytest.raises(ValueError):
        reserve_recovery_execution(
            EVENT_ID,
            invalid,
        )

    assert snapshot() == before


def test_existing_execution_guard_remains_active(
    isolated_db,
):
    seed_event()

    result = reserve_recovery_execution(
        EVENT_ID,
        INCIDENT_ID,
    )

    assert result.status == ReservationStatus.RESERVED

    before = snapshot()

    with pytest.raises(
        ValueError,
        match="Trusted execution authorization",
    ):
        transition_recovery_guarded(
            EVENT_ID,
            RecoveryStatus.RECOVERING,
            "Synthetic execution attempt",
        )

    assert snapshot() == before
