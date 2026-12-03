import pytest

import app.db.database as database
from app.core.incident_guard import get_recovery_lock
from app.db.repository import (
    get_recovery_state,
    record_recovery_verification_issue_guarded,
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
from tests.test_recovery_finalization import isolated_db


def prepare_verifying_recovery():
    event, state, history = make_recovery()
    save_recovery_guarded(event, state, history)

    event_id = str(event.event_id)

    seed_verifying_state(event_id)

    return event_id


@pytest.mark.parametrize(
    "verification_status,expected_status",
    [
        (VerificationStatus.FAILED, RecoveryStatus.FAILED),
        (VerificationStatus.UNKNOWN, RecoveryStatus.HOLD),
    ],
)
def test_verification_issue_records_state_audit_and_keeps_lock(
    isolated_db, verification_status, expected_status
):
    event_id = prepare_verifying_recovery()

    result = record_recovery_verification_issue_guarded(
        event_id,
        RecoveryVerificationResult(
            status=verification_status,
            verified=False,
            reasons=["Verification issue detected"],
        ),
    )

    assert result.status == expected_status
    assert get_recovery_state(event_id).status == expected_status

    lock = get_recovery_lock()
    assert lock is not None
    assert lock["event_id"] == event_id

    with database.get_connection() as connection:
        audit = connection.execute(
            """
            SELECT from_status, to_status, reason
            FROM recovery_audit_logs
            WHERE event_id = ?
            ORDER BY id DESC
            LIMIT 1
            """,
            (event_id,),
        ).fetchone()

    assert audit["from_status"] == RecoveryStatus.VERIFYING.value
    assert audit["to_status"] == expected_status.value
    assert "Verification issue detected" in audit["reason"]


def test_verified_result_is_rejected_and_lock_preserved(isolated_db):
    event_id = prepare_verifying_recovery()

    with pytest.raises(ValueError):
        record_recovery_verification_issue_guarded(
            event_id,
            RecoveryVerificationResult(
                status=VerificationStatus.VERIFIED,
                verified=True,
                reasons=["Caller supplied verified result"],
            ),
        )

    assert get_recovery_state(event_id).status == RecoveryStatus.VERIFYING
    assert get_recovery_lock()["event_id"] == event_id


def test_verification_issue_audit_failure_rolls_back(
    isolated_db, monkeypatch
):
    from unittest.mock import patch

    event_id = prepare_verifying_recovery()

    with database.get_connection() as connection:
        audit_count_before = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

    with patch("app.db.repository.datetime") as mocked_datetime:
        mocked_datetime.now.side_effect = RuntimeError(
            "Simulated audit timestamp failure"
        )

        with pytest.raises(
            RuntimeError,
            match="Simulated audit timestamp failure",
        ):
            record_recovery_verification_issue_guarded(
                event_id,
                RecoveryVerificationResult(
                    status=VerificationStatus.FAILED,
                    verified=False,
                    reasons=["Simulated verification failure"],
                ),
            )

    current = get_recovery_state(event_id)
    assert current.status == RecoveryStatus.VERIFYING

    lock = get_recovery_lock()
    assert lock is not None
    assert lock["event_id"] == event_id

    with database.get_connection() as connection:
        audit_count_after = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

    assert audit_count_after == audit_count_before
