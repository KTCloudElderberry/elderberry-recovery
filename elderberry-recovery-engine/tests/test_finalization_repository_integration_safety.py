import pytest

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
from tests.test_recovery_finalization import isolated_db


def test_untrusted_verified_result_cannot_complete_recovery(isolated_db):
    event, state, history = make_recovery()
    save_recovery_guarded(event, state, history)

    event_id = str(event.event_id)

    seed_verifying_state(event_id)

    verification = RecoveryVerificationResult(
        status=VerificationStatus.VERIFIED,
        verified=True,
        reasons=["Untrusted caller-supplied verification"],
    )

    with pytest.raises(ValueError, match="trusted"):
        finalize_recovery_guarded(event_id, verification)

    current = get_recovery_state(event_id)
    assert current.status == RecoveryStatus.VERIFYING

    lock = get_recovery_lock()
    assert lock is not None
    assert lock["event_id"] == event_id
