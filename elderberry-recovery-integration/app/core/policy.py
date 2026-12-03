from pydantic import BaseModel

from app.core.safety import SafetyContext, evaluate_safety
from app.models.events import FailureType
from app.models.recovery import RecoveryMode, RecoveryStatus


class PolicyDecision(BaseModel):
    mode: RecoveryMode
    allowed: bool
    next_status: RecoveryStatus
    reason: str


def evaluate_policy(
    failure_type: FailureType,
    context: SafetyContext,
    mode: RecoveryMode = RecoveryMode.AUTO,
) -> PolicyDecision:

    safety = evaluate_safety(failure_type, context)

    if not safety.allowed:
        return PolicyDecision(
            mode=mode,
            allowed=False,
            next_status=RecoveryStatus.HOLD,
            reason=safety.reason,
        )

    if mode == RecoveryMode.MANUAL:
        return PolicyDecision(
            mode=mode,
            allowed=True,
            next_status=RecoveryStatus.WAITING_APPROVAL,
            reason="Safety checks passed; manual approval required",
        )

    return PolicyDecision(
        mode=mode,
        allowed=True,
        next_status=RecoveryStatus.RECOVERING,
        reason="Mock safety checks passed; automatic recovery selected",
    )
