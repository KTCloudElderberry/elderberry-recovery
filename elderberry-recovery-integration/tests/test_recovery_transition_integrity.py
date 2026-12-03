import sqlite3

import pytest

import app.db.database as database
from app.core.incident_guard import get_recovery_lock
from app.db.repository import (
    get_recovery_state,
    save_recovery_guarded,
    transition_recovery_guarded,
)
from app.models.recovery import RecoveryStatus
from tests.test_incident_guard_integration import make_recovery


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "transition_integrity.db",
    )
    database.init_db()


def prepare_recovery():
    event, state, history = make_recovery()
    save_recovery_guarded(event, state, history)
    return str(event.event_id)


def read_history(event_id):
    with database.get_connection() as connection:
        return [
            (row["from_status"], row["to_status"], row["reason"])
            for row in connection.execute(
                """
                SELECT from_status, to_status, reason
                FROM recovery_audit_logs
                WHERE event_id = ?
                ORDER BY id
                """,
                (event_id,),
            ).fetchall()
        ]


def test_invalid_transition_preserves_state_and_history(isolated_db):
    event_id = prepare_recovery()
    before = read_history(event_id)

    with pytest.raises(ValueError, match="Invalid transition"):
        transition_recovery_guarded(
            event_id,
            RecoveryStatus.COMPLETED,
            "Invalid completion attempt",
        )

    assert get_recovery_state(event_id).status == RecoveryStatus.WAITING_APPROVAL
    assert read_history(event_id) == before
    assert get_recovery_lock()["event_id"] == event_id


def test_valid_transition_records_exact_audit(isolated_db):
    event_id = prepare_recovery()
    before = read_history(event_id)

    updated = transition_recovery_guarded(
        event_id,
        RecoveryStatus.HOLD,
        "Recovery placed on hold",
    )

    assert updated.status == RecoveryStatus.HOLD
    assert get_recovery_state(event_id).status == RecoveryStatus.HOLD
    assert read_history(event_id) == before + [
        (
            "WAITING_APPROVAL",
            "HOLD",
            "Recovery placed on hold",
        )
    ]
    assert get_recovery_lock()["event_id"] == event_id


def test_audit_failure_rolls_back_transition(isolated_db):
    event_id = prepare_recovery()
    before = read_history(event_id)

    with database.get_connection() as connection:
        connection.execute("""
            CREATE TRIGGER reject_transition_audit
            BEFORE INSERT ON recovery_audit_logs
            BEGIN
                SELECT RAISE(ABORT, 'Injected transition audit failure');
            END;
        """)

    with pytest.raises(
        sqlite3.IntegrityError,
        match="Injected transition audit failure",
    ):
        transition_recovery_guarded(
            event_id,
            RecoveryStatus.HOLD,
            "Should roll back",
        )

    assert get_recovery_state(event_id).status == RecoveryStatus.WAITING_APPROVAL
    assert read_history(event_id) == before
    assert get_recovery_lock()["event_id"] == event_id
