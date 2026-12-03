"""Bounded time policy for CNPG reentry metadata."""

from datetime import datetime, timezone, timedelta

from app.models.cnpg_reentry_approval import (
    CNPGReentryApproval,
)


def assess_reentry_time(
    *,
    approval,
    consumption,
    original_requested_at,
    now=None,
):
    if type(approval) is not CNPGReentryApproval:
        raise PermissionError("Invalid approval")

    approval = CNPGReentryApproval.model_validate(
        approval.model_dump()
    )

    if type(consumption) is not dict:
        raise PermissionError("Invalid consumption")

    if consumption.get("consumed") is not True:
        raise PermissionError("Approval not consumed")

    if consumption.get("execution_authorized") is not False:
        raise PermissionError("Unexpected execution authority")

    if consumption.get("promotion_authorized") is not False:
        raise PermissionError("Unexpected promotion authority")

    if consumption.get("approval_id") != str(
        approval.approval_id
    ):
        raise PermissionError("Approval identity mismatch")

    if consumption.get("operation_id") != str(
        approval.operation_id
    ):
        raise PermissionError("Operation identity mismatch")

    if original_requested_at != approval.original_requested_at:
        raise PermissionError("Original request mismatch")

    consumed_at = datetime.fromisoformat(
        consumption["consumed_at"]
    )

    if now is None:
        now = datetime.now(timezone.utc)

    for timestamp in (
        consumed_at,
        original_requested_at,
        now,
    ):
        if (
            timestamp.tzinfo is None
            or timestamp.utcoffset() is None
        ):
            raise PermissionError("Timezone required")

    if not (
        approval.approved_at
        <= consumed_at
        < approval.expires_at
    ):
        raise PermissionError("Invalid consumption chronology")

    if not consumed_at <= now < approval.expires_at:
        raise PermissionError("Reentry window expired")

    if not (
        timedelta(0)
        <= now - consumed_at
        <= timedelta(seconds=30)
    ):
        raise PermissionError("Consumption freshness expired")

    return {
        "operation_id": str(approval.operation_id),
        "approval_id": str(approval.approval_id),
        "original_requested_at": (
            original_requested_at.isoformat()
        ),
        "reentry_started_at": consumed_at.isoformat(),
        "reentry_expires_at": approval.expires_at.isoformat(),
        "time_policy_satisfied": True,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
