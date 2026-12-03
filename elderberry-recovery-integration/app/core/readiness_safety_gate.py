from pydantic import BaseModel

from app.models.readiness import (
    ReadinessStatus,
    StandbyReadinessResult,
)
from app.models.recovery import RecoveryStatus


class ReadinessGateDecision(BaseModel):
    allowed: bool
    next_status: RecoveryStatus
    reason: str


def evaluate_readiness_gate(
    readiness: StandbyReadinessResult,
) -> ReadinessGateDecision:
    """Fail closed until trusted infrastructure evidence is implemented."""

    if readiness.status == ReadinessStatus.NOT_READY:
        return ReadinessGateDecision(
            allowed=False,
            next_status=RecoveryStatus.HOLD,
            reason="Standby infrastructure is not ready",
        )

    if readiness.status == ReadinessStatus.UNKNOWN:
        return ReadinessGateDecision(
            allowed=False,
            next_status=RecoveryStatus.HOLD,
            reason="Standby readiness could not be verified",
        )

    return ReadinessGateDecision(
        allowed=False,
        next_status=RecoveryStatus.HOLD,
        reason=(
            "Standby appears ready, but trusted infrastructure "
            "evidence and primary fencing are not verified"
        ),
    )
