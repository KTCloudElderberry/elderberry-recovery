"""Read-only validation of durable reentry metadata."""

from app.db.cnpg_reentry_approval_repository import (
    CNPGReentryApprovalRepository,
)
from app.services.cnpg_reentry_context import (
    inspect_reentry_context,
)
from app.services.cnpg_reentry_time_policy import (
    assess_reentry_time,
)


def load_reentry_execution_context(
    *,
    connection,
    process_lock,
):
    process_lock.assert_owned()

    if connection.in_transaction:
        raise PermissionError("Idle connection required")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PermissionError("Foreign keys required")

    context = inspect_reentry_context(
        connection=connection,
    )

    operation_id = context["operation_id"]

    repository = CNPGReentryApprovalRepository(
        connection=connection,
    )

    approval = repository.load(
        operation_id=operation_id,
    )

    if approval is None:
        raise PermissionError("Durable approval missing")

    for field in (
        "event_id",
        "incident_id",
        "attempt_id",
        "operation_id",
    ):
        if str(getattr(approval, field)) != context[field]:
            raise PermissionError("Approval context mismatch")

    from datetime import datetime

    if approval.lock_acquired_at != datetime.fromisoformat(
        context["lock_acquired_at"]
    ):
        raise PermissionError("Approval lock mismatch")

    row = connection.execute("""
        SELECT operation_id, approval_id, consumed_at
        FROM main.cnpg_reentry_approval_consumptions
        WHERE operation_id = ?
    """, (operation_id,)).fetchone()

    if row is None:
        raise PermissionError("Durable consumption missing")

    if (
        row[0] != operation_id
        or row[1] != str(approval.approval_id)
    ):
        raise PermissionError("Consumption identity mismatch")

    consumption = {
        "operation_id": row[0],
        "approval_id": row[1],
        "consumed_at": row[2],
        "consumed": True,
        "execution_authorized": False,
        "promotion_authorized": False,
    }

    result = assess_reentry_time(
        approval=approval,
        consumption=consumption,
        original_requested_at=datetime.fromisoformat(
            context["requested_at"]
        ),
    )

    if inspect_reentry_context(
        connection=connection
    ) != context:
        raise PermissionError("Recovery context changed")

    if repository.load(
        operation_id=operation_id
    ) != approval:
        raise PermissionError("Approval changed")

    confirmed = connection.execute("""
        SELECT operation_id, approval_id, consumed_at
        FROM main.cnpg_reentry_approval_consumptions
        WHERE operation_id = ?
    """, (operation_id,)).fetchone()

    if confirmed is None or tuple(confirmed) != tuple(row):
        raise PermissionError("Consumption changed")

    process_lock.assert_owned()

    assess_reentry_time(
        approval=approval,
        consumption=consumption,
        original_requested_at=datetime.fromisoformat(
            context["requested_at"]
        ),
    )

    return {
        **context,
        **result,
        "durable_metadata_validated": True,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
