"""Explicit, single-use retry approval provider."""

from datetime import datetime, timezone
from uuid import uuid4

from app.models.recovery_retry_approval import (
    RecoveryRetryApproval,
)


class RetryApprovalProvider:

    def __init__(
        self,
        *,
        event_id,
        incident_id,
        previous_attempt_id,
        previous_operation_id,
        previous_lock_acquired_at,
        approved_by,
        confirmed,
    ):
        if confirmed is not True:
            raise PermissionError("Explicit approval required")

        if not isinstance(approved_by, str) or not approved_by.strip():
            raise PermissionError("Administrator identity required")

        self.event_id = event_id
        self.incident_id = incident_id
        self.previous_attempt_id = previous_attempt_id
        self.previous_operation_id = previous_operation_id
        self.previous_lock_acquired_at = previous_lock_acquired_at
        self.approved_by = approved_by
        self.approved_at = datetime.now(timezone.utc)
        self.used = False

    def __call__(
        self,
        *,
        connection,
        process_lock,
        event_id,
        incident_id,
        lock_acquired_at,
    ):
        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        if self.used:
            return None

        if (
            event_id != self.event_id
            or incident_id != self.incident_id
            or lock_acquired_at != self.previous_lock_acquired_at
        ):
            raise PermissionError("Retry approval context mismatch")

        rows = connection.execute("""
            SELECT e.status,
                   e.incident_status,
                   e.failure_type,
                   l.acquired_at,
                   o.attempt_id,
                   o.operation_id
            FROM main.recovery_events e
            JOIN main.recovery_execution_locks l
              ON l.event_id = e.event_id
            JOIN main.recovery_execution_operations o
              ON o.event_id = e.event_id
             AND o.incident_id = e.incident_id
             AND o.lock_acquired_at = l.acquired_at
            WHERE e.event_id = ?
              AND e.incident_id = ?
              AND l.lock_name = 'GLOBAL_RECOVERY'
              AND o.operation_id = ?
        """, (
            event_id,
            incident_id,
            self.previous_operation_id,
        )).fetchall()

        expected = (
            "HOLD",
            "OPEN",
            "SITE_OUTAGE",
            self.previous_lock_acquired_at,
            self.previous_attempt_id,
            self.previous_operation_id,
        )

        if [tuple(row) for row in rows] != [expected]:
            raise PermissionError("Retry operation context mismatch")

        approval = RecoveryRetryApproval(
            approval_id=str(uuid4()),
            event_id=event_id,
            incident_id=incident_id,
            previous_attempt_id=self.previous_attempt_id,
            previous_operation_id=self.previous_operation_id,
            previous_lock_acquired_at=lock_acquired_at,
            approved_at=self.approved_at,
            approved_by=self.approved_by,
        )

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        process_lock.assert_owned()

        self.used = True

        return {
            "approval": approval,
            "retry_authorized": False,
            "execution_authorized": False,
            "promotion_authorized": False,
        }
