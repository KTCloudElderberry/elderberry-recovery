from app.db.recovery_retry_approval_repository import (
    require_transaction,
)


def install_binding_schema(connection):
    require_transaction(connection)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS
        main.recovery_retry_fencing_bindings (
            approval_id TEXT PRIMARY KEY NOT NULL,
            event_id TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            lock_acquired_at TEXT NOT NULL,
            baseline_id TEXT NOT NULL,
            mode TEXT NOT NULL CHECK (
                mode IN ('AWS_COMPUTE', 'CNPG_DATABASE')
            ),
            UNIQUE (event_id, lock_acquired_at),
            FOREIGN KEY (approval_id)
                REFERENCES recovery_retry_generations(
                    approval_id
                )
        )
    """)

    for action in ("UPDATE", "DELETE"):
        connection.execute(f"""
            CREATE TRIGGER IF NOT EXISTS
            recovery_retry_fencing_no_{action.lower()}
            BEFORE {action}
            ON recovery_retry_fencing_bindings
            BEGIN
                SELECT RAISE(
                    ABORT, 'Immutable retry fencing binding'
                );
            END
        """)

    connection.execute("""
        CREATE TRIGGER IF NOT EXISTS
        recovery_retry_fencing_no_replace
        BEFORE INSERT ON recovery_retry_fencing_bindings
        WHEN EXISTS (
            SELECT 1
            FROM recovery_retry_fencing_bindings
            WHERE approval_id = NEW.approval_id
               OR (
                   event_id = NEW.event_id
                   AND lock_acquired_at =
                       NEW.lock_acquired_at
               )
        )
        BEGIN
            SELECT RAISE(
                ABORT, 'Duplicate retry fencing binding'
            );
        END
    """)


def record_retry_fencing_binding(
    *,
    connection,
    approval_id,
):
    require_transaction(connection)

    generation = connection.execute("""
        SELECT event_id,
               incident_id,
               previous_lock_acquired_at,
               new_lock_acquired_at
        FROM main.recovery_retry_generations
        WHERE approval_id = ?
    """, (approval_id,)).fetchone()

    if generation is None:
        raise PermissionError(
            "Retry generation required"
        )

    event_id, incident_id, previous, current = generation

    ownership = connection.execute("""
        SELECT e.incident_id,
               e.status,
               e.incident_status,
               e.failure_type,
               l.acquired_at
        FROM main.recovery_events e
        JOIN main.recovery_execution_locks l
          ON l.event_id = e.event_id
        WHERE e.event_id = ?
          AND l.lock_name = 'GLOBAL_RECOVERY'
    """, (event_id,)).fetchall()

    if [tuple(row) for row in ownership] != [(
        incident_id,
        "HOLD",
        "OPEN",
        "SITE_OUTAGE",
        previous,
    )]:
        raise PermissionError(
            "Previous recovery ownership mismatch"
        )

    baseline = connection.execute("""
        SELECT baseline_id
        FROM main.manual_fencing_baseline_bindings
        WHERE event_id = ?
          AND incident_id = ?
          AND lock_acquired_at = ?
    """, (
        event_id,
        incident_id,
        previous,
    )).fetchall()

    if len(baseline) != 1:
        raise PermissionError(
            "Historical baseline binding unavailable"
        )

    baseline_id = baseline[0][0]

    if not baseline_id:
        raise PermissionError(
            "Invalid baseline identity"
        )

    mode = connection.execute("""
        SELECT mode
        FROM main.manual_fencing_mode_bindings
        WHERE event_id = ?
          AND incident_id = ?
          AND lock_acquired_at = ?
          AND baseline_id = ?
    """, (
        event_id,
        incident_id,
        previous,
        baseline_id,
    )).fetchall()

    if [tuple(row) for row in mode] != [
        ("AWS_COMPUTE",)
    ]:
        raise PermissionError(
            "Unsupported historical fencing mode"
        )

    install_binding_schema(connection)

    connection.execute("""
        INSERT INTO main.recovery_retry_fencing_bindings (
            approval_id,
            event_id,
            incident_id,
            lock_acquired_at,
            baseline_id,
            mode
        )
        VALUES (?, ?, ?, ?, ?, ?)
    """, (
        approval_id,
        event_id,
        incident_id,
        current,
        baseline_id,
        "AWS_COMPUTE",
    ))

    return {
        "approval_id": approval_id,
        "event_id": event_id,
        "incident_id": incident_id,
        "lock_acquired_at": current,
        "baseline_id": baseline_id,
        "mode": "AWS_COMPUTE",
        "binding_recorded": True,
        "fresh_fencing_verified": False,
        "administrator_attestation_verified": False,
        "lock_rotated": False,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
