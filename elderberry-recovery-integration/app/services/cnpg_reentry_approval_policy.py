"""Fail-closed CNPG reentry approval lifecycle policy."""

from datetime import datetime, timezone

from app.models.cnpg_reentry_approval import (
    CNPGReentryApproval,
)


def assess_approval(
    *,
    approval,
    context,
    consumed,
    now=None,
):
    if type(approval) is not CNPGReentryApproval:
        raise PermissionError("Invalid approval")

    approval = CNPGReentryApproval.model_validate(
        approval.model_dump()
    )

    if type(consumed) is not bool:
        raise PermissionError("Invalid consumption state")

    if context.get("context_validated") is not True:
        raise PermissionError("Invalid recovery context")

    if context.get("execution_authorized") is not False:
        raise PermissionError("Unexpected execution authority")

    for field in (
        "event_id",
        "incident_id",
        "attempt_id",
        "operation_id",
    ):
        if str(getattr(approval, field)) != context[field]:
            raise PermissionError("Approval context mismatch")

    if approval.lock_acquired_at != datetime.fromisoformat(
        context["lock_acquired_at"]
    ):
        raise PermissionError("Lock mismatch")

    if approval.original_requested_at != datetime.fromisoformat(
        context["requested_at"]
    ):
        raise PermissionError("Request mismatch")

    if now is None:
        now = datetime.now(timezone.utc)

    if now.tzinfo is None or now.utcoffset() is None:
        raise PermissionError("Invalid current timestamp")

    if consumed:
        status = "CONSUMED"
    elif now < approval.approved_at:
        status = "FUTURE_DATED"
    elif now >= approval.expires_at:
        status = "EXPIRED"
    else:
        status = "ACTIVE"

    return {
        "status": status,
        "approval_id": str(approval.approval_id),
        "operation_id": str(approval.operation_id),
        "replacement_candidate": status == "EXPIRED",
        "consumption_candidate": status == "ACTIVE",
        "execution_authorized": False,
        "promotion_authorized": False,
    }
