"""Pure AUTO safety assessment.

This module cannot authorize or execute infrastructure recovery.
Evidence provenance must be verified by a separate trusted boundary.
"""

from datetime import datetime, timedelta, timezone
from enum import Enum

from pydantic import BaseModel, ConfigDict

from app.models.events import FailureType
from app.models.trusted_safety import (
    SafetyCheckStatus,
    TrustedSafetyEvidence,
)


MAX_EVIDENCE_AGE = timedelta(seconds=30)


class AutoSafetyStatus(str, Enum):
    ELIGIBLE = "ELIGIBLE"
    BLOCKED = "BLOCKED"


class AutoSafetyDecision(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: AutoSafetyStatus
    reason: str

    # This is an assessment, NOT an execution authorization.


def assess_auto_safety(
    *,
    incident_id: str,
    failure_type: FailureType,
    incident_open: bool,
    evidence: TrustedSafetyEvidence | None,
    now: datetime | None = None,
) -> AutoSafetyDecision:
    """Assess metadata only; never grant execution authority."""

    def blocked(reason: str) -> AutoSafetyDecision:
        return AutoSafetyDecision(
            status=AutoSafetyStatus.BLOCKED,
            reason=reason,
        )

    if failure_type != FailureType.SITE_OUTAGE:
        return blocked("Failure type is not eligible for AUTO recovery")

    if not incident_open:
        return blocked("Incident is not OPEN")

    if evidence is None:
        return blocked("Infrastructure evidence is missing")

    if evidence.incident_id != incident_id:
        return blocked("Evidence incident does not match")

    current = now or datetime.now(timezone.utc)

    if current.tzinfo is None or current.utcoffset() is None:
        return blocked("Current time must be timezone-aware")

    checks = {
        "recovery_site": evidence.recovery_site,
        "primary_fencing": evidence.primary_fencing,
        "replication": evidence.replication,
        "standby_readiness": evidence.standby_readiness,
    }

    timestamps = [evidence.collected_at]
    timestamps.extend(check.checked_at for check in checks.values())

    for checked_at in timestamps:
        if checked_at.tzinfo is None or checked_at.utcoffset() is None:
            return blocked("Evidence timestamp lacks timezone")

        age = current - checked_at

        if age < timedelta(0):
            return blocked("Evidence timestamp is in the future")

        if age > MAX_EVIDENCE_AGE:
            return blocked("Infrastructure evidence is stale")

    for name, check in checks.items():
        if check.status != SafetyCheckStatus.PASS:
            return blocked(f"{name} check is not PASS")

    return AutoSafetyDecision(
        status=AutoSafetyStatus.ELIGIBLE,
        reason=(
            "Metadata checks passed; trusted provenance, "
            "execution lock, and live revalidation are still required"
        ),
    )
