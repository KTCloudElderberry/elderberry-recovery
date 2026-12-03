from datetime import datetime, timezone

from app.db.recovery_retry_approval_repository import (
    require_transaction,
    load_retry_approval,
)
from app.services.manual_fencing_mode_binding import (
    require_fencing_mode,
)


def activate_retry_generation_in_transaction(
    *,
    connection,
    process_lock,
    approval_id,
    now,
):
    require_transaction(connection)
    process_lock.assert_owned()

    approval = load_retry_approval(
        connection=connection,
        approval_id=approval_id,
    )

    approval.require_fresh(now=now)
    approval.require_fresh(
        now=datetime.now(timezone.utc)
    )

    rows = connection.execute("""
        SELECT g.event_id,
               g.incident_id,
               g.previous_lock_acquired_at,
               g.new_lock_acquired_at,
               g.new_attempt_id,
               b.baseline_id,
               b.mode
        FROM main.recovery_retry_generations g
        JOIN main.recovery_retry_fencing_bindings b
          ON b.approval_id = g.approval_id
         AND b.event_id = g.event_id
         AND b.incident_id = g.incident_id
         AND b.lock_acquired_at =
             g.new_lock_acquired_at
        JOIN main.recovery_retry_consumptions c
          ON c.approval_id = g.approval_id
         AND c.new_attempt_id = g.new_attempt_id
        WHERE g.approval_id = ?
          AND c.previous_operation_id = ?
    """, (
        approval_id,
        approval.previous_operation_id,
    )).fetchall()

    if len(rows) != 1:
        raise PermissionError(
            "Unique retry generation required"
        )

    (
        event_id,
        incident_id,
        previous,
        current,
        attempt_id,
        baseline_id,
        mode,
    ) = rows[0]

    if (
        event_id != approval.event_id
        or incident_id != approval.incident_id
        or previous != approval.previous_lock_acquired_at
        or mode != "AWS_COMPUTE"
    ):
        raise PermissionError(
            "Retry generation identity mismatch"
        )

    connection.execute(
        "SAVEPOINT retry_generation_activation"
    )

    try:
        changed = connection.execute("""
            UPDATE main.recovery_execution_locks
            SET acquired_at = ?
            WHERE lock_name = 'GLOBAL_RECOVERY'
              AND event_id = ?
              AND acquired_at = ?
              AND EXISTS (
                  SELECT 1
                  FROM main.recovery_events e
                  WHERE e.event_id = ?
                    AND e.incident_id = ?
                    AND e.status = 'HOLD'
                    AND e.incident_status = 'OPEN'
                    AND e.failure_type = 'SITE_OUTAGE'
              )
        """, (
            current,
            event_id,
            previous,
            event_id,
            incident_id,
        )).rowcount

        if changed != 1:
            raise PermissionError(
                "Recovery generation transition rejected"
            )

        if connection.execute(
            "PRAGMA foreign_key_check"
        ).fetchall():
            raise PermissionError(
                "Generation foreign key violation"
            )

        process_lock.assert_owned()

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        connection.execute(
            "RELEASE SAVEPOINT retry_generation_activation"
        )

    except BaseException:
        connection.execute(
            "ROLLBACK TO SAVEPOINT retry_generation_activation"
        )

        connection.execute(
            "RELEASE SAVEPOINT retry_generation_activation"
        )

        raise

    return {
        "approval_id": approval_id,
        "event_id": event_id,
        "incident_id": incident_id,
        "lock_acquired_at": current,
        "new_attempt_id": attempt_id,
        "baseline_id": baseline_id,
        "fencing_mode": mode,
        "lock_rotated": True,
        "transaction_committed": False,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
