from pydantic import BaseModel

from app.models.events import FailureType
from app.models.recovery import RecoveryStatus


class SafetyContext(BaseModel):
    recovery_site_available: bool = False
    primary_fenced: bool = False
    replication_healthy: bool = False


class SafetyDecision(BaseModel):
    allowed: bool
    next_status: RecoveryStatus
    reason: str


def evaluate_safety(
    failure_type: FailureType,
    context: SafetyContext,
) -> SafetyDecision:

    if failure_type == FailureType.RECOVERY_UNAVAILABLE:
        return SafetyDecision(
            allowed=False,
            next_status=RecoveryStatus.HOLD,
            reason="Recovery site unavailable",
        )

    if not context.recovery_site_available:
        return SafetyDecision(
            allowed=False,
            next_status=RecoveryStatus.HOLD,
            reason="Recovery site is not available",
        )

    if not context.primary_fenced:
        return SafetyDecision(
            allowed=False,
            next_status=RecoveryStatus.HOLD,
            reason="Primary fencing not confirmed",
        )

    if not context.replication_healthy:
        return SafetyDecision(
            allowed=False,
            next_status=RecoveryStatus.HOLD,
            reason="Replication health not confirmed",
        )

    return SafetyDecision(
        allowed=True,
        next_status=RecoveryStatus.WAITING_APPROVAL,
        reason="Mock safety checks passed; approval required",
    )
