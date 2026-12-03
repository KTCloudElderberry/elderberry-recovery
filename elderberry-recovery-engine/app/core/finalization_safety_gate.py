from pydantic import BaseModel

from app.models.recovery import RecoveryStatus
from app.models.verification import (
    RecoveryVerificationResult,
    VerificationStatus,
)


class FinalizationGateDecision(BaseModel):
    allowed: bool
    next_status: RecoveryStatus
    reason: str


def evaluate_finalization_gate(
    verification: RecoveryVerificationResult,
) -> FinalizationGateDecision:
    """Fail closed until trusted recovery completion evidence exists."""

    if verification.status == VerificationStatus.FAILED:
        return FinalizationGateDecision(
            allowed=False,
            next_status=RecoveryStatus.HOLD,
            reason="Recovery verification failed; manual investigation required",
        )

    if verification.status == VerificationStatus.UNKNOWN:
        return FinalizationGateDecision(
            allowed=False,
            next_status=RecoveryStatus.HOLD,
            reason="Recovery verification evidence is incomplete",
        )

    return FinalizationGateDecision(
        allowed=False,
        next_status=RecoveryStatus.HOLD,
        reason=(
            "Verification checks passed, but trusted recovery execution "
            "and completion evidence has not been established"
        ),
    )
