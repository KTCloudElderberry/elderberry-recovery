"""Bind fencing observations to an owned recovery context."""

from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class FencingContext:
    event_id: str
    incident_id: str
    lock_acquired_at: str
    baseline_id: str


def load_fencing_context(
    *,
    connection,
    process_lock,
    event_id,
    incident_id, participate_in_transaction=False,
):
    process_lock.assert_owned()

    if type(participate_in_transaction) is not bool:
        raise TypeError("Invalid transaction ownership")

    if participate_in_transaction:
        if not connection.in_transaction:
            raise RuntimeError(
                "Active outer transaction required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError(
                "Foreign keys required"
            )

        if connection.execute(
            "SELECT name FROM sqlite_temp_master "
            "WHERE type IN ('table', 'view', 'trigger') "
            "LIMIT 1"
        ).fetchone() is not None:
            raise PermissionError(
                "Temporary database objects prohibited"
            )

    elif connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone() != (1,):
        raise PermissionError("Foreign keys required")

    for value in (event_id, incident_id):
        if type(value) is not str or not value.strip():
            raise ValueError("Invalid recovery identity")

    rows = connection.execute("""
        SELECT e.event_id,
               e.incident_id,
               l.acquired_at,
               b.baseline_id
        FROM main.recovery_events AS e
        JOIN main.recovery_execution_locks AS l
          ON l.event_id = e.event_id
        JOIN main.manual_fencing_baseline_bindings AS b
          ON b.event_id = e.event_id
         AND b.incident_id = e.incident_id
         AND b.lock_acquired_at = l.acquired_at
        WHERE e.event_id = ?
          AND e.incident_id = ?
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
          AND e.status IN (
              'HOLD', 'VALIDATING',
              'RECOVERING', 'VERIFYING'
          )
          AND l.lock_name = 'GLOBAL_RECOVERY'
    """, (event_id, incident_id)).fetchall()

    if not rows:
        tables = {
            row[0]
            for row in connection.execute("""
                SELECT name
                FROM main.sqlite_master
                WHERE type = 'table'
            """)
        }

        if "recovery_retry_fencing_bindings" in tables:
            rows = connection.execute("""
                SELECT e.event_id,
                       e.incident_id,
                       l.acquired_at,
                       b.baseline_id
                FROM main.recovery_events e
                JOIN main.recovery_execution_locks l
                  ON l.event_id = e.event_id
                JOIN main.recovery_retry_fencing_bindings b
                  ON b.event_id = e.event_id
                 AND b.incident_id = e.incident_id
                 AND b.lock_acquired_at = l.acquired_at
                WHERE e.event_id = ?
                  AND e.incident_id = ?
                  AND e.incident_status = 'OPEN'
                  AND e.failure_type = 'SITE_OUTAGE'
                  AND e.status IN (
                      'HOLD', 'RECOVERING'
                  )
                  AND l.lock_name = 'GLOBAL_RECOVERY'
            """, (event_id, incident_id)).fetchall()

            if len(rows) == 1:
                from app.services.manual_fencing_mode_binding import (
                    require_fencing_mode,
                )

                require_fencing_mode(
                    connection=connection,
                    event_id=event_id,
                    incident_id=incident_id,
                    lock_acquired_at=rows[0][2],
                    baseline_id=rows[0][3],
                )

    if len(rows) != 1:
        raise PermissionError(
            "Unique fencing context required"
        )

    values = tuple(rows[0])

    if any(
        type(value) is not str or not value.strip()
        for value in values
    ):
        raise PermissionError("Invalid fencing context")

    process_lock.assert_owned()

    return FencingContext(*values)


def collect_bound_fencing_evidence(
    *,
    connection,
    process_lock,
    event_id,
    incident_id,
    session,
    plan,
    expected_update_id,
):
    from app.services.aws_integrated_evidence_collector import (
        collect_integrated_evidence,
    )

    from app.services.persistent_fencing_interlock import (
        inspect_persistent_fencing_evidence,
    )

    context = load_fencing_context(
        connection=connection,
        process_lock=process_lock,
        event_id=event_id,
        incident_id=incident_id,
    )

    historical = inspect_persistent_fencing_evidence(
        connection=connection,
        process_lock=process_lock,
        event_id=event_id,
        incident_id=incident_id,
    )

    if historical["baseline_id"] != context.baseline_id:
        raise PermissionError("WAL baseline mismatch")

    def context_guard():
        current = load_fencing_context(
            connection=connection,
            process_lock=process_lock,
            event_id=event_id,
            incident_id=incident_id,
        )

        if current != context:
            raise PermissionError(
                "Recovery context changed"
            )

        return True

    observed = collect_integrated_evidence(
        session=session,
        plan=plan,
        expected_update_id=expected_update_id,
        process_lock=process_lock,
        context_guard=context_guard,
    )

    context_guard()

    current_historical = inspect_persistent_fencing_evidence(
        connection=connection,
        process_lock=process_lock,
        event_id=event_id,
        incident_id=incident_id,
    )

    if current_historical != historical:
        raise PermissionError(
            "Historical evidence changed"
        )

    if (
        observed["operation_id"] != plan.operation_id
        or observed["expected_update_id"] != expected_update_id
        or observed["execution_authorized"] is not False
        or observed["promotion_authorized"] is not False
        or observed["persistent_fencing_verified"] is not False
    ):
        raise PermissionError(
            "Unexpected fencing observation authority"
        )

    process_lock.assert_owned()

    return {
        "context": context,
        "historical": historical,
        "aws_observation": observed,
        "collected_at": datetime.now(timezone.utc),
        "status": "HOLD",
        "execution_authorized": False,
        "promotion_authorized": False,
        "persistent_fencing_verified": False,
    }
