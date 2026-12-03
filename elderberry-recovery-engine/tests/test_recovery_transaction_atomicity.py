from datetime import datetime, timezone
from uuid import uuid4

import pytest

import app.db.database as database
from app.db.repository import save_recovery_guarded
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryState, RecoveryStatus


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "atomicity_test.db",
    )
    database.init_db()


def make_recovery(status):
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source="pytest-atomicity",
        detected_at=datetime.now(timezone.utc),
        description="Transaction atomicity test",
    )

    initial = RecoveryState(event_id=str(event.event_id))
    validating = RecoveryState(
        event_id=str(event.event_id),
        status=RecoveryStatus.VALIDATING,
    )
    final = RecoveryState(
        event_id=str(event.event_id),
        status=status,
        reason="Test state",
    )

    return event, final, [initial, validating, final]


def assert_database_empty():
    with database.get_connection() as connection:
        for table in (
            "recovery_events",
            "recovery_audit_logs",
            "recovery_execution_locks",
        ):
            count = connection.execute(
                f"SELECT COUNT(*) FROM {table}"
            ).fetchone()[0]
            assert count == 0, table


def test_audit_insert_failure_rolls_back_event(isolated_db):
    with database.get_connection() as connection:
        connection.execute("""
            CREATE TRIGGER reject_audit_insert
            BEFORE INSERT ON recovery_audit_logs
            BEGIN
                SELECT RAISE(ABORT, 'Injected audit failure');
            END;
        """)

    event, state, history = make_recovery(RecoveryStatus.HOLD)

    with pytest.raises(Exception, match="Injected audit failure"):
        save_recovery_guarded(event, state, history)

    assert_database_empty()


def test_lock_insert_failure_rolls_back_all(isolated_db):
    with database.get_connection() as connection:
        connection.execute("""
            CREATE TRIGGER reject_lock_insert
            BEFORE INSERT ON recovery_execution_locks
            BEGIN
                SELECT RAISE(ABORT, 'Injected lock failure');
            END;
        """)

    event, state, history = make_recovery(
        RecoveryStatus.WAITING_APPROVAL
    )

    with pytest.raises(Exception, match="Injected lock failure"):
        save_recovery_guarded(event, state, history)

    assert_database_empty()
