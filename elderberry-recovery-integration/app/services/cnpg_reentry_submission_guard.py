"""Read-only submission history guard."""

from app.services.cnpg_reentry_candidate import (
    is_reentry_candidate,
)


def assert_undispatched_candidate(*, connection, history):
    if not is_reentry_candidate(history):
        raise PermissionError("Invalid reentry candidate")

    if connection.in_transaction:
        raise PermissionError("Idle connection required")

    operation_id = history[-1].operation.operation_id

    rows = connection.execute("""
        SELECT revision, status
        FROM main.recovery_execution_journal
        WHERE operation_id = ?
        ORDER BY revision
    """, (operation_id,)).fetchall()

    if [tuple(row) for row in rows] != [
        (0, "INTENT_RECORDED")
    ]:
        raise PermissionError("Unexpected execution history")

    table = connection.execute("""
        SELECT type
        FROM main.sqlite_master
        WHERE name = 'cnpg_live_submissions'
    """).fetchone()

    if table is not None:
        if table[0] != "table":
            raise PermissionError("Invalid submission storage")

        existing = connection.execute("""
            SELECT COUNT(*)
            FROM main.cnpg_live_submissions
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()[0]

        if existing != 0:
            raise PermissionError("Existing submission detected")

    return {
        "operation_id": operation_id,
        "dispatch_marker_present": False,
        "submission_record_present": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
