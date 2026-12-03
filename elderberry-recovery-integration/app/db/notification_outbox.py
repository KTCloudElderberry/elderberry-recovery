"""Transactional notification outbox for recovery failures."""

import sqlite3
from datetime import datetime, timezone

from app.models.recovery import RecoveryStatus


NOTIFICATION_TYPES = {
    RecoveryStatus.HOLD: "RECOVERY_HOLD",
    RecoveryStatus.FAILED: "RECOVERY_FAILED",
}


def insert_recovery_alert(
    connection: sqlite3.Connection,
    event_id: str,
    status: RecoveryStatus,
    reason: str,
) -> bool:
    """Insert a HOLD/FAILED alert in the caller's transaction."""

    notification_type = NOTIFICATION_TYPES.get(status)

    if notification_type is None:
        return False

    cursor = connection.execute(
        """
        INSERT INTO recovery_notifications
        (
            event_id,
            notification_type,
            message,
            delivery_status,
            created_at
        )
        VALUES (?, ?, ?, 'PENDING', ?)
        ON CONFLICT(event_id) DO NOTHING
        """,
        (
            event_id,
            notification_type,
            reason or f"Recovery entered {status.value}",
            datetime.now(timezone.utc).isoformat(),
        ),
    )

    return cursor.rowcount == 1
