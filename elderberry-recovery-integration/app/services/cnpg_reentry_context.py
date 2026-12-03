"""Validate the durable context of a held CNPG intent."""

from datetime import datetime

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
    JournalConflictError,
)
from app.services.cnpg_reentry_submission_guard import (
    assert_undispatched_candidate,
)


def inspect_reentry_context(*, connection):
    if connection.in_transaction:
        raise PermissionError("Idle connection required")

    repository = RecoveryExecutionJournalRepository(
        connection=connection,
    )

    try:
        history = repository.list_locked_operations()
    except JournalConflictError as error:
        raise PermissionError(
            "Recovery journal context mismatch"
        ) from error

    result = assert_undispatched_candidate(
        connection=connection,
        history=history,
    )

    operation = history[-1].operation

    rows = connection.execute("""
        SELECT e.event_id,
               e.incident_id,
               e.status,
               e.incident_status,
               e.failure_type,
               e.reason,
               l.acquired_at
        FROM main.recovery_events AS e
        JOIN main.recovery_execution_locks AS l
          ON l.event_id = e.event_id
        WHERE l.lock_name = 'GLOBAL_RECOVERY'
    """).fetchall()

    if len(rows) != 1:
        raise PermissionError("Unique recovery lock required")

    row = rows[0]

    if (
        row[0] != operation.event_id
        or row[1] != operation.incident_id
        or row[2] != "HOLD"
        or row[3] != "OPEN"
        or row[4] != "SITE_OUTAGE"
        or row[5] != "SUCCESSOR_EXECUTION_REVIEW_REQUIRED"
        or datetime.fromisoformat(row[6])
            != operation.lock_acquired_at
    ):
        raise PermissionError("Recovery context mismatch")

    if repository.list_locked_operations() != history:
        raise PermissionError("Execution history changed")

    return {
        **result,
        "event_id": operation.event_id,
        "incident_id": operation.incident_id,
        "attempt_id": operation.attempt_id,
        "lock_acquired_at": operation.lock_acquired_at.isoformat(),
        "requested_at": operation.requested_at.isoformat(),
        "context_validated": True,
        "execution_authorized": False,
    }
