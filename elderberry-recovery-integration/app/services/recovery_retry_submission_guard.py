from app.db.recovery_retry_approval_repository import (
    require_transaction,
)

from app.services.recovery_retry_candidate import (
    validate_retry_candidate,
)


def inspect_retry_submission_history(
    *,
    connection,
    approval,
    now,
):
    require_transaction(connection)

    validate_retry_candidate(
        connection=connection,
        approval=approval,
        now=now,
    )

    operations = connection.execute("""
        SELECT operation_id, stage
        FROM main.recovery_execution_operations
        WHERE event_id = ?
          AND incident_id = ?
          AND attempt_id = ?
          AND lock_acquired_at = ?
    """, (
        approval.event_id,
        approval.incident_id,
        approval.previous_attempt_id,
        approval.previous_lock_acquired_at,
    )).fetchall()

    operations = [tuple(row) for row in operations]

    if len(operations) != 2:
        raise PermissionError(
            "Unexpected previous attempt stages"
        )

    stages = {
        stage: operation_id
        for operation_id, stage in operations
    }

    if set(stages) != {
        "PRIMARY_FENCING",
        "CNPG_PROMOTION",
    }:
        raise PermissionError(
            "Unsupported previous attempt"
        )

    if (
        stages["CNPG_PROMOTION"]
        != approval.previous_operation_id
    ):
        raise PermissionError(
            "CNPG operation mismatch"
        )

    fencing_history = connection.execute("""
        SELECT revision, status
        FROM main.recovery_execution_journal
        WHERE operation_id = ?
        ORDER BY revision
    """, (
        stages["PRIMARY_FENCING"],
    )).fetchall()

    if [tuple(row) for row in fencing_history] != [
        (0, "INTENT_RECORDED"),
        (1, "MANUAL_ATTESTED"),
    ]:
        raise PermissionError(
            "Unexpected fencing history"
        )

    storage = connection.execute("""
        SELECT type
        FROM main.sqlite_master
        WHERE name = 'cnpg_live_submissions'
    """).fetchall()

    if storage:
        if [tuple(row) for row in storage] != [
            ("table",)
        ]:
            raise PermissionError(
                "Invalid CNPG submission storage"
            )

        existing = connection.execute("""
            SELECT COUNT(*)
            FROM main.cnpg_live_submissions
            WHERE operation_id = ?
               OR event_id = ?
               OR incident_id = ?
               OR fencing_operation_id = ?
        """, (
            approval.previous_operation_id,
            approval.event_id,
            approval.incident_id,
            stages["PRIMARY_FENCING"],
        )).fetchone()[0]

        if existing != 0:
            raise PermissionError(
                "Existing CNPG submission detected"
            )

    return {
        "event_id": approval.event_id,
        "incident_id": approval.incident_id,
        "previous_operation_id":
            approval.previous_operation_id,
        "previous_fencing_operation_id":
            stages["PRIMARY_FENCING"],
        "dispatch_marker_present": True,
        "submission_table_present": bool(storage),
        "submission_record_present": False,
        "live_cluster_verified": False,
        "submission_absence_verified": False,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
