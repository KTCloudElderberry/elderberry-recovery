"""Prepare and validate a retry for same-cycle worker handoff."""

from app.services.recovery_retry_coordinator import (
    prepare_fresh_retry,
)

from app.services.recovery_retry_readback import (
    validate_committed_retry,
)



def hold_committed_retry(
    *,
    connection,
    process_lock,
    approval,
    prepared,
):
    from app.models.recovery import RecoveryStatus

    from app.db.recovery_orchestration_repository import (
        RecoveryOrchestrationRepository,
    )

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if prepared["transaction_committed"] is not True:
        raise PermissionError("Committed retry required")

    if prepared["dispatch_performed"] is not False:
        raise PermissionError("Dispatch state uncertain")

    manual, successor = prepared["reentry_result"]

    operation = successor.operation

    if (
        operation.event_id != approval.event_id
        or operation.incident_id != approval.incident_id
        or operation.attempt_id
            != prepared["new_attempt_id"]
        or operation.stage.value != "CNPG_PROMOTION"
        or successor.revision != 0
        or successor.status.value != "INTENT_RECORDED"
    ):
        raise PermissionError("Retry operation mismatch")

    generation = operation.lock_acquired_at.isoformat()

    if generation == approval.previous_lock_acquired_at:
        raise PermissionError("Retry generation not rotated")

    rows = connection.execute("""
        SELECT e.status
        FROM main.recovery_events e
        JOIN main.recovery_execution_locks l
          ON l.event_id = e.event_id
        JOIN main.recovery_execution_operations o
          ON o.event_id = e.event_id
         AND o.incident_id = e.incident_id
         AND o.lock_acquired_at = l.acquired_at
        WHERE e.event_id = ?
          AND e.incident_id = ?
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
          AND l.lock_name = 'GLOBAL_RECOVERY'
          AND l.acquired_at = ?
          AND o.operation_id = ?
          AND o.attempt_id = ?
    """, (
        operation.event_id,
        operation.incident_id,
        generation,
        operation.operation_id,
        operation.attempt_id,
    )).fetchall()

    if rows != [("RECOVERING",)]:
        raise PermissionError("Retry ownership mismatch")

    process_lock.assert_owned()

    repository = RecoveryOrchestrationRepository(
        connection=connection,
        process_lock=process_lock,
    )

    repository.transition_owned(
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        attempt_id=operation.attempt_id,
        lock_acquired_at=operation.lock_acquired_at,
        expected_status=RecoveryStatus.RECOVERING,
        new_status=RecoveryStatus.HOLD,
        reason="RETRY_POSTCOMMIT_READBACK_FAILED",
    )

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Unfinished HOLD transaction")

    current = connection.execute("""
        SELECT e.status, e.incident_status, l.acquired_at
        FROM main.recovery_events e
        JOIN main.recovery_execution_locks l
          ON l.event_id = e.event_id
        WHERE e.event_id = ?
          AND e.incident_id = ?
          AND l.lock_name = 'GLOBAL_RECOVERY'
    """, (
        operation.event_id,
        operation.incident_id,
    )).fetchall()

    if current != [("HOLD", "OPEN", generation)]:
        raise RuntimeError("Retry HOLD readback failed")


def prepare_retry_handoff(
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
    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    prepared = prepare_fresh_retry(
        connection=connection,
        process_lock=process_lock,
        approval=approval,
        confirmations=confirmations,
        baseline=baseline,
        manual_fencing_target=manual_fencing_target,
        cnpg_target=cnpg_target,
        safety_observation=safety_observation,
        safety_started_at=safety_started_at,
        aws_session=aws_session,
    )

    try:
        validated = validate_committed_retry(
            connection=connection,
            process_lock=process_lock,
            prepared=prepared,
        )

        if validated["readback_verified"] is not True:
            raise PermissionError("Retry readback required")

        for key in (
            "dispatch_performed",
            "execution_authorized",
            "promotion_authorized",
        ):
            if validated[key] is not False:
                raise PermissionError(
                    "Unexpected retry handoff authority"
                )

        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Unfinished retry transaction")

    except Exception:
        hold_committed_retry(
            connection=connection,
            process_lock=process_lock,
            approval=approval,
            prepared=prepared,
        )
        raise

    return {
        "prepared": prepared,
        "manual_entry": validated["manual_entry"],
        "successor_entry": validated["successor_entry"],
        "repository": validated["repository"],
        "handoff_prepared": True,
        "dispatch_performed": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
