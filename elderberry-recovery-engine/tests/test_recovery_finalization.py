import pytest

import app.db.database as database
from app.core.incident_guard import get_recovery_lock
from app.db.repository import (
    finalize_recovery_guarded,
    get_recovery_state,
    save_recovery_guarded,
    transition_recovery_guarded,
)
from app.models.recovery import RecoveryStatus
from app.models.verification import (
    RecoveryVerificationResult,
    VerificationStatus,
)
from tests.test_incident_guard_integration import make_recovery
from tests.recovery_state_fixture import seed_verifying_state


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    db_path = tmp_path / "recovery_finalization_test.db"
    monkeypatch.setattr(database, "DB_PATH", db_path)
    database.init_db()
    return db_path


def prepare_verifying_recovery():
    event, state, history = make_recovery()
    save_recovery_guarded(event, state, history)
    event_id = str(event.event_id)

    seed_verifying_state(event_id)
    return event_id


def make_verification(status, verified):
    return RecoveryVerificationResult(
        status=status,
        verified=verified,
        reasons=["Caller-supplied verification evidence"],
    )


@pytest.mark.parametrize(
    "status,verified",
    [
        (VerificationStatus.VERIFIED, True),
        (VerificationStatus.FAILED, False),
        (VerificationStatus.UNKNOWN, False),
    ],
)
def test_untrusted_finalization_is_denied_and_preserves_state(
    isolated_db, status, verified
):
    event_id = prepare_verifying_recovery()

    with database.get_connection() as connection:
        audit_before = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

    with pytest.raises(ValueError, match="trusted evidence required"):
        finalize_recovery_guarded(
            event_id, make_verification(status, verified)
        )

    assert get_recovery_state(event_id).status == RecoveryStatus.VERIFYING
    assert get_recovery_lock()["event_id"] == event_id

    with database.get_connection() as connection:
        audit_after = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

    assert audit_after == audit_before


def test_finalization_before_verifying_is_denied(isolated_db):
    event, state, history = make_recovery()
    save_recovery_guarded(event, state, history)
    event_id = str(event.event_id)

    with pytest.raises(ValueError, match="trusted evidence required"):
        finalize_recovery_guarded(
            event_id,
            make_verification(VerificationStatus.VERIFIED, True),
        )

    assert get_recovery_state(event_id).status == RecoveryStatus.WAITING_APPROVAL
    assert get_recovery_lock()["event_id"] == event_id


def test_finalization_without_lock_is_denied(isolated_db):
    with pytest.raises(ValueError, match="trusted evidence required"):
        finalize_recovery_guarded(
            "nonexistent-event",
            make_verification(VerificationStatus.VERIFIED, True),
        )

    assert get_recovery_lock() is None


def test_denied_finalization_does_not_change_audit_or_lock(isolated_db):
    event_id = prepare_verifying_recovery()

    with database.get_connection() as connection:
        audit_before = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

    with pytest.raises(ValueError, match="trusted evidence required"):
        finalize_recovery_guarded(
            event_id,
            make_verification(VerificationStatus.VERIFIED, True),
        )

    with database.get_connection() as connection:
        audit_after = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

    assert audit_after == audit_before
    assert get_recovery_lock()["event_id"] == event_id
    assert get_recovery_state(event_id).status == RecoveryStatus.VERIFYING
