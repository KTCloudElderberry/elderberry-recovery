import sqlite3
from datetime import datetime

from app.models.recovery_retry_approval import (
    RecoveryRetryApproval,
)


def require_transaction(connection):
    if not isinstance(connection, sqlite3.Connection):
        raise TypeError("SQLite connection required")

    if not connection.in_transaction:
        raise PermissionError("Active transaction required")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PermissionError("Foreign keys required")


def install_retry_approval_schema(connection):
    require_transaction(connection)

    statements = (
        """
        CREATE TABLE IF NOT EXISTS recovery_retry_approvals (
            approval_id TEXT PRIMARY KEY NOT NULL,
            event_id TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            previous_attempt_id TEXT NOT NULL,
            previous_operation_id TEXT NOT NULL UNIQUE,
            previous_lock_acquired_at TEXT NOT NULL,
            approved_at TEXT NOT NULL,
            approved_by TEXT NOT NULL
        )
        """,
        """
        CREATE TRIGGER IF NOT EXISTS
        recovery_retry_approvals_no_update
        BEFORE UPDATE ON recovery_retry_approvals
        BEGIN
            SELECT RAISE(ABORT, 'Immutable retry approval');
        END
        """,
        """
        CREATE TRIGGER IF NOT EXISTS
        recovery_retry_approvals_no_delete
        BEFORE DELETE ON recovery_retry_approvals
        BEGIN
            SELECT RAISE(ABORT, 'Immutable retry approval');
        END
        """,
        """
        CREATE TRIGGER IF NOT EXISTS
        recovery_retry_approvals_no_replace
        BEFORE INSERT ON recovery_retry_approvals
        WHEN EXISTS (
            SELECT 1
            FROM recovery_retry_approvals
            WHERE approval_id = NEW.approval_id
               OR previous_operation_id =
                  NEW.previous_operation_id
        )
        BEGIN
            SELECT RAISE(ABORT, 'Duplicate retry approval');
        END
        """,
    )

    for statement in statements:
        connection.execute(statement)


def record_retry_approval(
    *,
    connection,
    approval,
    now,
):
    require_transaction(connection)

    if type(approval) is not RecoveryRetryApproval:
        raise TypeError("Invalid retry approval")

    approval.require_fresh(now=now)

    install_retry_approval_schema(connection)

    connection.execute("""
        INSERT INTO main.recovery_retry_approvals (
            approval_id,
            event_id,
            incident_id,
            previous_attempt_id,
            previous_operation_id,
            previous_lock_acquired_at,
            approved_at,
            approved_by
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        approval.approval_id,
        approval.event_id,
        approval.incident_id,
        approval.previous_attempt_id,
        approval.previous_operation_id,
        approval.previous_lock_acquired_at,
        approval.approved_at.isoformat(),
        approval.approved_by,
    ))

    return approval


def load_retry_approval(
    *,
    connection,
    approval_id,
):
    row = connection.execute("""
        SELECT approval_id,
               event_id,
               incident_id,
               previous_attempt_id,
               previous_operation_id,
               previous_lock_acquired_at,
               approved_at,
               approved_by
        FROM main.recovery_retry_approvals
        WHERE approval_id = ?
    """, (approval_id,)).fetchone()

    if row is None:
        raise PermissionError("Retry approval not found")

    return RecoveryRetryApproval(
        approval_id=row[0],
        event_id=row[1],
        incident_id=row[2],
        previous_attempt_id=row[3],
        previous_operation_id=row[4],
        previous_lock_acquired_at=row[5],
        approved_at=datetime.fromisoformat(row[6]),
        approved_by=row[7],
    )
