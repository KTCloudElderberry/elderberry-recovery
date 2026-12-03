"""Repository execution boundary regression tests.

These tests describe the desired fail-closed behavior.
No production database or infrastructure is used.
"""

from datetime import datetime, timezone
from uuid import uuid4

import pytest

import app.db.database as database
from app.db.repository import (
    save_recovery_guarded,
    transition_recovery_guarded,
)
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryState, RecoveryStatus


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "repository_execution_boundary.db",
    )
    database.init_db()
    return database


def make_event_and_history(status):
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source="repository-boundary-test",
        detected_at=datetime.now(timezone.utc),
        description="Test-only failure",
    )

    states = [
        RecoveryState(event_id=str(event.event_id)),
        RecoveryState(
            event_id=str(event.event_id),
            status=RecoveryStatus.VALIDATING,
        ),
        RecoveryState(
            event_id=str(event.event_id),
            status=status,
            reason="Test-only state",
        ),
    ]

    return event, states[-1], states


def test_direct_recovering_save_is_denied(isolated_db):
    event, state, history = make_event_and_history(
        RecoveryStatus.RECOVERING
    )

    with pytest.raises(ValueError, match="execution"):
        save_recovery_guarded(event, state, history)

    with isolated_db.get_connection() as connection:
        count = connection.execute(
            "SELECT COUNT(*) FROM recovery_events"
        ).fetchone()[0]

    assert count == 0


def test_direct_recovering_transition_is_denied(isolated_db):
    event, state, history = make_event_and_history(
        RecoveryStatus.WAITING_APPROVAL
    )

    save_recovery_guarded(event, state, history)

    event_id = str(event.event_id)

    with isolated_db.get_connection() as connection:
        audit_before = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

    with pytest.raises(ValueError, match="execution"):
        transition_recovery_guarded(
            event_id,
            RecoveryStatus.RECOVERING,
            "Untrusted execution request",
        )

    with isolated_db.get_connection() as connection:
        row = connection.execute(
            "SELECT status FROM recovery_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()

        audit_after = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

        lock = connection.execute(
            "SELECT event_id FROM recovery_execution_locks "
            "WHERE lock_name = ?",
            ("GLOBAL_RECOVERY",),
        ).fetchone()

    assert row["status"] == RecoveryStatus.WAITING_APPROVAL.value
    assert audit_after == audit_before
    assert lock["event_id"] == event_id
