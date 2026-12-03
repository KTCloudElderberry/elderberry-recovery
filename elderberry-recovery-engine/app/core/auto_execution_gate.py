"""Fail-closed AUTO execution preparation gate.

No trusted live infrastructure provider is connected yet.
This module never grants execution permission.
"""

from enum import Enum

from pydantic import BaseModel, ConfigDict

from app.core.auto_safety_gate import (
    AutoSafetyDecision,
    AutoSafetyStatus,
)


class AutoExecutionStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


class AutoExecutionDecision(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: AutoExecutionStatus
    reason: str


def evaluate_auto_execution(
    assessment: AutoSafetyDecision | None,
) -> AutoExecutionDecision:
    """Reject execution until a trusted live provider is integrated."""

    if not isinstance(assessment, AutoSafetyDecision):
        return AutoExecutionDecision(
            status=AutoExecutionStatus.BLOCKED,
            reason="Valid safety assessment is required",
        )

    if assessment.status != AutoSafetyStatus.ELIGIBLE:
        return AutoExecutionDecision(
            status=AutoExecutionStatus.BLOCKED,
            reason="Safety metadata assessment did not pass",
        )

    return AutoExecutionDecision(
        status=AutoExecutionStatus.BLOCKED,
        reason=(
            "Trusted live infrastructure evidence, "
            "atomic execution reservation, and "
            "pre-execution revalidation are not implemented"
        ),
    )
