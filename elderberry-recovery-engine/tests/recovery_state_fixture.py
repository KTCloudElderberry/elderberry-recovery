"""Test-only recovery state preparation.

Never use this module from application code.
Only isolated pytest databases are permitted.
"""

from datetime import datetime, timezone
from pathlib import Path

import app.db.database as database
from app.models.recovery import RecoveryStatus


def require_isolated_test_db():
    """Reject non-pytest and production database paths."""
    db_path = Path(database.DB_PATH).resolve()
    production_path = (
        Path(__file__).resolve().parents[1] / "recovery.db"
    ).resolve()

    if db_path == production_path:
        raise RuntimeError("Production recovery.db is forbidden")

    if "pytest-" not in str(db_path):
        raise RuntimeError("Only pytest temporary databases are permitted")

    if not db_path.is_file():
        raise RuntimeError("Test database must already exist")

    return db_path


def seed_verifying_state(event_id):
    """Prepare a historical VERIFYING state in an isolated test DB."""
    require_isolated_test_db()

    with database.get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        row = connection.execute(
            """
            SELECT e.status
            FROM recovery_events AS e
            JOIN recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND l.lock_name = ?
            """,
            (event_id, "GLOBAL_RECOVERY"),
        ).fetchone()

        if row is None:
            raise ValueError("Test event must own recovery lock")

        if row["status"] != RecoveryStatus.WAITING_APPROVAL.value:
            raise ValueError("Unexpected test recovery state")

        transitions = [
            (
                RecoveryStatus.WAITING_APPROVAL,
                RecoveryStatus.RECOVERING,
                "Test fixture: historical recovery",
            ),
            (
                RecoveryStatus.RECOVERING,
                RecoveryStatus.VERIFYING,
                "Test fixture: historical verification",
            ),
        ]

        for previous, current, reason in transitions:
            cursor = connection.execute(
                """
                UPDATE recovery_events
                SET status = ?, reason = ?
                WHERE event_id = ? AND status = ?
                """,
                (
                    current.value,
                    reason,
                    event_id,
                    previous.value,
                ),
            )

            if cursor.rowcount != 1:
                raise ValueError("Test state transition failed")

            connection.execute(
                """
                INSERT INTO recovery_audit_logs
                (event_id, from_status, to_status, reason, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    previous.value,
                    current.value,
                    reason,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

    return event_id
