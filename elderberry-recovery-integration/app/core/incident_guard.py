import sqlite3
from datetime import datetime, timezone

from app.db.database import get_connection

LOCK_NAME = "GLOBAL_RECOVERY"


def acquire_recovery_lock(event_id: str) -> bool:
    """Acquire the global recovery lock atomically."""
    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        try:
            connection.execute(
                """
                INSERT INTO recovery_execution_locks
                    (lock_name, event_id, acquired_at)
                VALUES (?, ?, ?)
                """,
                (
                    LOCK_NAME,
                    event_id,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
        except sqlite3.IntegrityError:
            connection.rollback()
            return False

    return True


def release_recovery_lock(event_id: str) -> bool:
    """Fail closed until verified recovery completion is implemented.

    Ownership alone is insufficient to authorize lock release.
    """
    return False


def get_recovery_lock() -> dict | None:
    """Return the current global recovery lock."""
    with get_connection() as connection:
        row = connection.execute(
            """
            SELECT lock_name, event_id, acquired_at
            FROM recovery_execution_locks
            WHERE lock_name = ?
            """,
            (LOCK_NAME,),
        ).fetchone()

    return dict(row) if row else None
