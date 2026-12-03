"""Read-only ownership checks for retry continuation."""

from app.services.recovery_retry_lifecycle_policy import (
    assess_retry_lifecycle,
    RetryLifecycleDecision,
)


def assess_owned_retry(
    *,
    connection,
    process_lock,
    event_id,
    incident_id,
    attempt_id,
    lock_acquired_at,
    elapsed_seconds,
    max_seconds=300,
):
    def stop(reason):
        return RetryLifecycleDecision(False, reason)

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if not all(
        isinstance(value, str) and value.strip()
        for value in (
            event_id,
            incident_id,
            attempt_id,
            lock_acquired_at,
        )
    ):
        return stop("RETRY_IDENTITY_REQUIRED")

    rows = connection.execute("""
        SELECT status, incident_status
        FROM main.recovery_events
        WHERE event_id = ?
          AND incident_id = ?
    """, (
        event_id,
        incident_id,
    )).fetchall()

    if len(rows) != 1:
        return stop("RETRY_CONTEXT_MISMATCH")

    status, incident_status = rows[0]

    decision = assess_retry_lifecycle(
        expected_event_id=event_id,
        expected_incident_id=incident_id,
        event_id=event_id,
        incident_id=incident_id,
        status=status,
        incident_status=incident_status,
        elapsed_seconds=elapsed_seconds,
        max_seconds=max_seconds,
    )

    if not decision.continue_running:
        return decision

    locks = connection.execute("""
        SELECT event_id, acquired_at
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
    """).fetchall()

    if locks != [(event_id, lock_acquired_at)]:
        return stop("RETRY_LOCK_OWNERSHIP_CHANGED")

    attempts = connection.execute("""
        SELECT DISTINCT attempt_id
        FROM main.recovery_execution_operations
        WHERE event_id = ?
          AND incident_id = ?
          AND lock_acquired_at = ?
    """, (
        event_id,
        incident_id,
        lock_acquired_at,
    )).fetchall()

    if attempts != [(attempt_id,)]:
        return stop("RETRY_ATTEMPT_OWNERSHIP_CHANGED")

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Unexpected active transaction")

    return decision
