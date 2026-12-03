from datetime import datetime, timezone
from uuid import uuid4

import pytest

import app.db.database as database
from app.db.repository import RecoveryLockConflict, save_recovery_guarded
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryState, RecoveryStatus


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    db_path = tmp_path / "incident_guard_test.db"
    monkeypatch.setattr(database, "DB_PATH", db_path)
    database.init_db()
    return db_path


def make_recovery():
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source="pytest-incident-guard",
        detected_at=datetime.now(timezone.utc),
        description="Repository lock test",
    )

    state = RecoveryState(
        event_id=str(event.event_id),
        status=RecoveryStatus.WAITING_APPROVAL,
        reason="Test-only approval state",
    )

    history = [
        RecoveryState(event_id=str(event.event_id)),
        RecoveryState(
            event_id=str(event.event_id),
            status=RecoveryStatus.VALIDATING,
        ),
        state,
    ]

    return event, state, history


def test_global_recovery_lock_blocks_second_event(isolated_db):
    first_event, first_state, first_history = make_recovery()
    second_event, second_state, second_history = make_recovery()

    save_recovery_guarded(first_event, first_state, first_history)

    with pytest.raises(RecoveryLockConflict):
        save_recovery_guarded(
            second_event,
            second_state,
            second_history,
        )

    with database.get_connection() as connection:
        events = connection.execute(
            "SELECT event_id FROM recovery_events"
        ).fetchall()

        audits = connection.execute(
            "SELECT event_id FROM recovery_audit_logs"
        ).fetchall()

        locks = connection.execute(
            "SELECT lock_name, event_id FROM recovery_execution_locks"
        ).fetchall()

    assert len(events) == 1
    assert events[0]["event_id"] == str(first_event.event_id)

    assert len(audits) == 3
    assert all(
        row["event_id"] == str(first_event.event_id)
        for row in audits
    )

    assert len(locks) == 1
    assert locks[0]["lock_name"] == "GLOBAL_RECOVERY"
    assert locks[0]["event_id"] == str(first_event.event_id)


def test_concurrent_recovery_lock_allows_only_one(isolated_db):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    first = make_recovery()
    second = make_recovery()
    barrier = Barrier(2)

    def attempt(recovery):
        event, state, history = recovery
        barrier.wait(timeout=5)

        try:
            save_recovery_guarded(event, state, history)
            return "SUCCESS"
        except RecoveryLockConflict:
            return "CONFLICT"

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(attempt, first),
            executor.submit(attempt, second),
        ]
        results = [future.result(timeout=10) for future in futures]

    assert sorted(results) == ["CONFLICT", "SUCCESS"]

    with database.get_connection() as connection:
        event_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_events"
        ).fetchone()[0]

        audit_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs"
        ).fetchone()[0]

        lock_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_execution_locks"
        ).fetchone()[0]

    assert event_count == 1
    assert audit_count == 3
    assert lock_count == 1


def test_other_event_cannot_release_recovery_lock(isolated_db):
    from app.core.incident_guard import (
        get_recovery_lock,
        release_recovery_lock,
    )

    owner_event, owner_state, owner_history = make_recovery()
    other_event, _, _ = make_recovery()

    save_recovery_guarded(
        owner_event,
        owner_state,
        owner_history,
    )

    released = release_recovery_lock(str(other_event.event_id))

    assert released is False

    lock = get_recovery_lock()

    assert lock is not None
    assert lock["lock_name"] == "GLOBAL_RECOVERY"
    assert lock["event_id"] == str(owner_event.event_id)


def test_lock_owner_cannot_release_before_verified_completion(isolated_db):
    from app.core.incident_guard import (
        get_recovery_lock,
        release_recovery_lock,
    )

    event, state, history = make_recovery()

    save_recovery_guarded(event, state, history)

    event_id = str(event.event_id)

    assert state.status == RecoveryStatus.WAITING_APPROVAL
    assert get_recovery_lock() is not None

    released = release_recovery_lock(event_id)

    assert released is False

    lock = get_recovery_lock()

    assert lock is not None
    assert lock["event_id"] == event_id

    with database.get_connection() as connection:
        event_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_events"
        ).fetchone()[0]

        audit_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs"
        ).fetchone()[0]

    assert event_count == 1
    assert audit_count == 3
