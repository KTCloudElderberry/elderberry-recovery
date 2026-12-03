import pytest

from app.core.finalization_safety_gate import evaluate_finalization_gate
from app.models.recovery import RecoveryStatus
from app.models.verification import (
    RecoveryVerificationResult,
    VerificationStatus,
)


@pytest.mark.parametrize(
    "status,verified",
    [
        (VerificationStatus.VERIFIED, True),
        (VerificationStatus.FAILED, False),
        (VerificationStatus.UNKNOWN, False),
    ],
)
def test_untrusted_finalization_is_denied(status, verified):
    verification = RecoveryVerificationResult(
        status=status,
        verified=verified,
        reasons=["Untrusted verification evidence"],
    )

    decision = evaluate_finalization_gate(verification)

    assert decision.allowed is False
    assert decision.next_status == RecoveryStatus.HOLD
