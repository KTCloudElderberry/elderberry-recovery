"""Collect fresh evidence and atomically prepare retry reentry."""

from datetime import datetime, timezone
from uuid import uuid4

from app.models.recovery_retry_approval import (
    RecoveryRetryApproval,
)

from app.services.recovery_retry_fresh_evidence import (
    collect_retry_fresh_evidence,
)

from app.services.recovery_retry_atomic_boundary import (
    retry_atomic_boundary,
)

from app.services.recovery_retry_reentry_transaction import (
    prepare_retry_reentry_in_transaction,
)


def prepare_fresh_retry(
    *,
    connection,
    process_lock,
    approval,
    confirmations,
    baseline,
    manual_fencing_target,
    cnpg_target,
    safety_observation,
    safety_started_at,
    aws_session=None,
):
    if type(approval) is not RecoveryRetryApproval:
        raise TypeError("Typed retry approval required")

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    approval.require_fresh(now=datetime.now(timezone.utc))

    evidence = collect_retry_fresh_evidence(
        connection=connection,
        process_lock=process_lock,
        approval=approval,
        baseline=baseline,
        aws_session=aws_session,
    )

    for key in (
        "retry_authorized",
        "execution_authorized",
        "promotion_authorized",
    ):
        if evidence[key] is not False:
            raise PermissionError(
                "Unexpected evidence authority"
            )

    new_attempt_id = str(uuid4())

    with retry_atomic_boundary(
        connection=connection,
        process_lock=process_lock,
    ):
        approval.require_fresh(now=datetime.now(timezone.utc))

        prepared = prepare_retry_reentry_in_transaction(
            connection=connection,
            process_lock=process_lock,
            approval=approval,
            new_attempt_id=new_attempt_id,
            confirmations=confirmations,
            baseline=baseline,
            assessment=evidence["assessment"],
            manual_fencing_target=manual_fencing_target,
            cnpg_target=cnpg_target,
            safety_observation=safety_observation,
            safety_started_at=safety_started_at,
        )

        for key in (
            "transaction_committed",
            "retry_authorized",
            "execution_authorized",
            "promotion_authorized",
        ):
            if prepared[key] is not False:
                raise PermissionError(
                    "Unexpected preparation authority"
                )

        if (
            prepared["event_id"] != approval.event_id
            or prepared["incident_id"] != approval.incident_id
            or prepared["new_attempt_id"] != new_attempt_id
            or prepared["approval_id"] != approval.approval_id
        ):
            raise PermissionError(
                "Retry preparation identity mismatch"
            )

        process_lock.assert_owned()

        approval.require_fresh(now=datetime.now(timezone.utc))

    if connection.in_transaction:
        raise RuntimeError(
            "Retry transaction not completed"
        )

    process_lock.assert_owned()

    return {
        **prepared,
        "transaction_committed": True,
        "dispatch_performed": False,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
