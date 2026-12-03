"""Persistence operations for recovery HOLD notifications."""

from datetime import datetime, timezone

from app.db.database import get_connection


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def list_notifications(limit: int = 50) -> list[dict]:
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")

    with get_connection() as connection:
        rows = connection.execute(
            """
            SELECT id, event_id, notification_type,
                   message, delivery_status, attempt_count,
                   created_at, sent_at, acknowledged_at,
                   last_error
            FROM recovery_notifications
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()

    return [dict(row) for row in rows]


def count_unacknowledged_notifications() -> int:
    with get_connection() as connection:
        row = connection.execute(
            """
            SELECT COUNT(*)
            FROM recovery_notifications
            WHERE acknowledged_at IS NULL
            """
        ).fetchone()

    return int(row[0])


def acknowledge_notification(notification_id: int) -> bool:
    if notification_id <= 0:
        return False

    with get_connection() as connection:
        cursor = connection.execute(
            """
            UPDATE recovery_notifications
            SET acknowledged_at = ?
            WHERE id = ?
              AND acknowledged_at IS NULL
            """,
            (_utc_now(), notification_id),
        )

    return cursor.rowcount == 1


def list_pending_notifications(limit: int = 20) -> list[dict]:
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")

    with get_connection() as connection:
        rows = connection.execute(
            """
            SELECT id, event_id, notification_type,
                   message, delivery_status, attempt_count,
                   created_at
            FROM recovery_notifications
            WHERE delivery_status = 'PENDING'
            ORDER BY id ASC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()

    return [dict(row) for row in rows]


def mark_notification_sent(notification_id: int) -> bool:
    with get_connection() as connection:
        cursor = connection.execute(
            """
            UPDATE recovery_notifications
            SET delivery_status = 'SENT',
                sent_at = ?,
                last_error = NULL,
                attempt_count = attempt_count + 1
            WHERE id = ?
              AND delivery_status = 'SENDING'
            """,
            (_utc_now(), notification_id),
        )

    return cursor.rowcount == 1


def mark_notification_failed(
    notification_id: int,
    error: str,
) -> bool:
    with get_connection() as connection:
        cursor = connection.execute(
            """
            UPDATE recovery_notifications
            SET delivery_status = 'FAILED',
                last_error = ?,
                attempt_count = attempt_count + 1
            WHERE id = ?
              AND delivery_status = 'SENDING'
            """,
            (error[:500], notification_id),
        )

    return cursor.rowcount == 1


def claim_pending_notification() -> dict | None:
    """Atomically claim one pending notification for delivery."""

    import os

    minimum_id = int(
        os.getenv(
            "ELDERBERRY_NOTIFICATION_MIN_ID",
            "0",
        )
    )

    if minimum_id < 0:
        raise ValueError("Invalid notification delivery boundary")


    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        row = connection.execute(
            """
            SELECT id, event_id, notification_type,
                   message, delivery_status, attempt_count,
                   created_at,
                   (
                       SELECT e.detected_at
                       FROM recovery_events AS e
                       WHERE e.event_id = recovery_notifications.event_id
                   ) AS detected_at
            FROM recovery_notifications
            WHERE delivery_status = 'PENDING'
              AND attempt_count < 3
              AND id > ?
            ORDER BY id ASC
            LIMIT 1
            """,
            (minimum_id,),
        ).fetchone()

        if row is None:
            return None

        cursor = connection.execute(
            """
            UPDATE recovery_notifications
            SET delivery_status = 'SENDING'
            WHERE id = ?
              AND delivery_status = 'PENDING'
              AND attempt_count < 3
            """,
            (row["id"],),
        )

        if cursor.rowcount != 1:
            raise RuntimeError("Notification claim failed")

        claimed = dict(row)
        claimed["delivery_status"] = "SENDING"

    return claimed


def retry_failed_notification(notification_id: int) -> bool:
    """Return a failed notification to PENDING if retries remain."""

    with get_connection() as connection:
        cursor = connection.execute(
            """
            UPDATE recovery_notifications
            SET delivery_status = 'PENDING',
                last_error = NULL
            WHERE id = ?
              AND delivery_status = 'FAILED'
              AND attempt_count < 3
            """,
            (notification_id,),
        )

    return cursor.rowcount == 1


def get_notification_by_id(notification_id: int) -> dict | None:
    """Read a notification by ID without changing its state."""

    with get_connection() as connection:
        row = connection.execute(
            """
            SELECT id, event_id, notification_type,
                   delivery_status, attempt_count,
                   created_at, sent_at, acknowledged_at,
                   last_error
            FROM recovery_notifications
            WHERE id = ?
            """,
            (notification_id,),
        ).fetchone()

    return dict(row) if row is not None else None
