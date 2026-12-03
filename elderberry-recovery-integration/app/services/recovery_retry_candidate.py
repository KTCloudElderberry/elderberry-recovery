import sqlite3

from app.models.recovery_retry_approval import (
    RecoveryRetryApproval,
)


def validate_retry_candidate(
    *,
    connection,
    approval,
    now,
):
    if not isinstance(connection, sqlite3.Connection):
        raise TypeError("SQLite connection required")

    if type(approval) is not RecoveryRetryApproval:
        raise TypeError("Invalid retry approval")

    if not connection.in_transaction:
        raise PermissionError("Active transaction required")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PermissionError("Foreign keys required")

    approval.require_fresh(now=now)

    event = connection.execute("""
        SELECT incident_id, status,
               incident_status, failure_type
        FROM main.recovery_events
        WHERE event_id = ?
    """, (approval.event_id,)).fetchone()

    if event != (
        approval.incident_id,
        "HOLD",
        "OPEN",
        "SITE_OUTAGE",
    ):
        raise PermissionError("Invalid recovery event")

    locks = connection.execute("""
        SELECT event_id, acquired_at
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
    """).fetchall()

    if locks != [(
        approval.event_id,
        approval.previous_lock_acquired_at,
    )]:
        raise PermissionError("Recovery lock mismatch")

    operation = connection.execute("""
        SELECT event_id, incident_id,
               attempt_id, lock_acquired_at
        FROM main.recovery_execution_operations
        WHERE operation_id = ?
    """, (
        approval.previous_operation_id,
    )).fetchone()

    if operation != (
        approval.event_id,
        approval.incident_id,
        approval.previous_attempt_id,
        approval.previous_lock_acquired_at,
    ):
        raise PermissionError("Operation binding mismatch")

    history = connection.execute("""
        SELECT revision, status
        FROM main.recovery_execution_journal
        WHERE operation_id = ?
        ORDER BY revision
    """, (
        approval.previous_operation_id,
    )).fetchall()

    expected = [
        (0, "INTENT_RECORDED"),
        (1, "DISPATCHING"),
        (2, "RECONCILE_REQUIRED"),
        (3, "HOLD"),
    ]

    if history != expected:
        raise PermissionError("Unsupported retry history")

    return {
        "event_id": approval.event_id,
        "incident_id": approval.incident_id,
        "previous_attempt_id":
            approval.previous_attempt_id,
        "previous_operation_id":
            approval.previous_operation_id,
        "previous_lock_acquired_at":
            approval.previous_lock_acquired_at,
        "candidate_identity_validated": True,
        "submission_absence_verified": False,
        "persistent_fencing_verified": False,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
