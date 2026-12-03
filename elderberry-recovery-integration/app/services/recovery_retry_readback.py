"""Validate committed retry journal before worker handoff."""

from datetime import datetime, timezone

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)


def validate_committed_retry(
    *,
    connection,
    process_lock,
    prepared,
):
    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if prepared["transaction_committed"] is not True:
        raise PermissionError("Committed retry required")

    for key in (
        "dispatch_performed",
        "retry_authorized",
        "execution_authorized",
        "promotion_authorized",
    ):
        if prepared[key] is not False:
            raise PermissionError(
                "Unexpected retry authority"
            )

    manual, successor = prepared["reentry_result"]

    if (
        manual.status.value != "MANUAL_ATTESTED"
        or manual.revision != 1
        or successor.status.value != "INTENT_RECORDED"
        or successor.revision != 0
        or manual.operation.stage.value != "PRIMARY_FENCING"
        or successor.operation.stage.value != "CNPG_PROMOTION"
    ):
        raise PermissionError("Invalid retry journal sequence")

    for entry in (manual, successor):
        operation = entry.operation

        if (
            operation.event_id != prepared["event_id"]
            or operation.incident_id != prepared["incident_id"]
            or operation.attempt_id != prepared["new_attempt_id"]
            or operation.lock_acquired_at.isoformat()
                != prepared["lock_acquired_at"]
            or entry.execution_authorized is not False
            or entry.lock_release_allowed is not False
        ):
            raise PermissionError("Retry identity mismatch")

    if successor.operation.predecessor_operation_ids != (
        manual.operation.operation_id,
    ):
        raise PermissionError("Retry predecessor mismatch")

    repository = RecoveryExecutionJournalRepository(
        connection=connection,
    )

    if repository.list_locked_operations() != (
        manual,
        successor,
    ):
        raise PermissionError("Retry journal readback mismatch")

    row = connection.execute("""
        SELECT e.status, e.incident_status, l.acquired_at
        FROM main.recovery_events e
        JOIN main.recovery_execution_locks l
          ON l.event_id = e.event_id
        WHERE e.event_id = ?
          AND e.incident_id = ?
          AND l.lock_name = 'GLOBAL_RECOVERY'
          AND e.failure_type = 'SITE_OUTAGE'
    """, (
        prepared["event_id"],
        prepared["incident_id"],
    )).fetchall()

    if row != [
        (
            "RECOVERING",
            "OPEN",
            prepared["lock_acquired_at"],
        )
    ]:
        raise PermissionError("Retry recovery context changed")

    age = (
        datetime.now(timezone.utc)
        - successor.operation.requested_at
    ).total_seconds()

    if not 0 <= age <= 30:
        raise PermissionError("Retry successor expired")

    process_lock.assert_owned()

    return {
        "manual_entry": manual,
        "successor_entry": successor,
        "repository": repository,
        "readback_verified": True,
        "dispatch_performed": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
