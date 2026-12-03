from uuid import uuid4

from app.models.recovery_retry_approval import (
    require_uuid,
)


def resolve_recovery_attempt(
    *,
    connection,
    event_id,
    incident_id,
    lock_acquired_at,
):
    tables = connection.execute("""
        SELECT name
        FROM main.sqlite_master
        WHERE type = 'table'
          AND name IN (
              'recovery_retry_approvals',
              'recovery_retry_consumptions',
              'recovery_retry_generations',
              'recovery_retry_fencing_bindings'
          )
    """).fetchall()

    previous = connection.execute("""
        SELECT COUNT(*)
        FROM main.recovery_execution_operations
        WHERE event_id = ?
          AND lock_acquired_at <> ?
    """, (
        event_id,
        lock_acquired_at,
    )).fetchone()[0]

    if not tables:
        if previous:
            raise PermissionError(
                "Historical attempt requires retry binding"
            )

        return str(uuid4())

    if len(tables) != 4:
        raise PermissionError(
            "Incomplete retry schema"
        )

    rows = connection.execute("""
        SELECT g.new_attempt_id,
               g.approval_id
        FROM main.recovery_retry_generations g
        JOIN main.recovery_retry_consumptions c
          ON c.approval_id = g.approval_id
         AND c.new_attempt_id = g.new_attempt_id
        JOIN main.recovery_retry_approvals a
          ON a.approval_id = g.approval_id
         AND a.event_id = g.event_id
         AND a.incident_id = g.incident_id
         AND a.previous_lock_acquired_at =
             g.previous_lock_acquired_at
         AND a.previous_operation_id =
             c.previous_operation_id
        JOIN main.recovery_retry_fencing_bindings b
          ON b.approval_id = g.approval_id
         AND b.event_id = g.event_id
         AND b.incident_id = g.incident_id
         AND b.lock_acquired_at =
             g.new_lock_acquired_at
        JOIN main.recovery_execution_locks l
          ON l.event_id = g.event_id
         AND l.acquired_at =
             g.new_lock_acquired_at
        JOIN main.recovery_events e
          ON e.event_id = g.event_id
         AND e.incident_id = g.incident_id
        WHERE g.event_id = ?
          AND g.incident_id = ?
          AND g.new_lock_acquired_at = ?
          AND l.lock_name = 'GLOBAL_RECOVERY'
          AND e.status = 'HOLD'
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
    """, (
        event_id,
        incident_id,
        lock_acquired_at,
    )).fetchall()

    if not rows:
        if previous:
            raise PermissionError(
                "Retry attempt binding unavailable"
            )

        return str(uuid4())

    if len(rows) != 1 or not previous:
        raise PermissionError(
            "Invalid retry attempt context"
        )

    attempt_id = rows[0][0]

    require_uuid(attempt_id)

    if connection.execute("""
        SELECT COUNT(*)
        FROM main.recovery_execution_operations
        WHERE attempt_id = ?
           OR (
               event_id = ?
               AND lock_acquired_at = ?
           )
    """, (
        attempt_id,
        event_id,
        lock_acquired_at,
    )).fetchone()[0]:
        raise PermissionError(
            "Retry attempt already contains operations"
        )

    return attempt_id
