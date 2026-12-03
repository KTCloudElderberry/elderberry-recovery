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
def test_untrusted_verification_cannot_finalize(status, verified):
    verification = RecoveryVerificationResult(
        status=status,
        verified=verified,
        reasons=["Mock verification evidence"],
    )

    decision = evaluate_finalization_gate(verification)

    assert decision.allowed is False
    assert decision.next_status == RecoveryStatus.HOLD
    assert decision.reason


def test_verified_result_still_requires_trusted_evidence():
    verification = RecoveryVerificationResult(
        status=VerificationStatus.VERIFIED,
        verified=True,
        reasons=["All mock checks passed"],
    )

    decision = evaluate_finalization_gate(verification)

    assert decision.allowed is False
    assert "trusted recovery execution" in decision.reason
