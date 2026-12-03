
"""Durable fencing mode binding."""

import os

MODES = frozenset({"AWS_COMPUTE", "CNPG_DATABASE"})


def current_fencing_mode():
    mode = os.environ.get(
        "ELDERBERRY_MANUAL_FENCING_MODE",
        "AWS_COMPUTE",
    )
    if mode not in MODES:
        raise PermissionError("INVALID_FENCING_MODE")
    return mode


def fencing_checks_complete(status, reason):
    mode = current_fencing_mode()

    prefix = {
        "AWS_COMPUTE":
            "AWS_MANAGED_FENCING_CHECKS_COMPLETE;",
        "CNPG_DATABASE":
            "CNPG_DATABASE_FENCING_CHECKS_COMPLETE;",
    }[mode]

    if status != "UNKNOWN" or type(reason) is not str:
        return False

    if reason.startswith(prefix):
        return True

    historical_prefix = (
        "HISTORICAL_EC2_EVIDENCE_AVAILABLE;"
        " CURRENT_AWS_CHECKS_COMPLETED;"
        " evidence_id="
    )

    if mode != "AWS_COMPUTE":
        return False

    administrator_prefix = (
        "ADMINISTRATOR_HISTORICAL_EC2_EVIDENCE_AVAILABLE;"
        " CURRENT_AWS_CHECKS_COMPLETED;"
        " evidence_id="
    )

    if reason.startswith(administrator_prefix):
        historical_prefix = administrator_prefix
    elif not reason.startswith(historical_prefix):
        return False

    evidence_id = reason[len(historical_prefix):].split(";", 1)[0]

    from uuid import UUID

    try:
        return str(UUID(evidence_id)) == evidence_id
    except (ValueError, TypeError):
        return False


def install_mode_schema(connection):
    if not connection.in_transaction:
        raise RuntimeError("Transaction required")

    connection.execute("""
        CREATE TABLE IF NOT EXISTS manual_fencing_mode_bindings (
            event_id TEXT PRIMARY KEY,
            incident_id TEXT NOT NULL,
            lock_acquired_at TEXT NOT NULL,
            baseline_id TEXT NOT NULL,
            mode TEXT NOT NULL CHECK(
                mode IN ('AWS_COMPUTE', 'CNPG_DATABASE')
            ),
            FOREIGN KEY(event_id)
                REFERENCES recovery_events(event_id)
        )
    """)

    connection.execute("""
        CREATE TRIGGER IF NOT EXISTS
        manual_fencing_mode_no_replace
        BEFORE INSERT ON manual_fencing_mode_bindings
        WHEN EXISTS (
            SELECT 1 FROM manual_fencing_mode_bindings
            WHERE event_id = NEW.event_id
        )
        BEGIN
            SELECT RAISE(ABORT, 'Immutable fencing mode');
        END
    """)

    for action in ("UPDATE", "DELETE"):
        connection.execute(f"""
            CREATE TRIGGER IF NOT EXISTS
            manual_fencing_mode_no_{action.lower()}
            BEFORE {action}
            ON manual_fencing_mode_bindings
            BEGIN
                SELECT RAISE(ABORT, 'Immutable fencing mode');
            END
        """)


def bind_fencing_mode(
    *, connection, event_id, incident_id,
    lock_acquired_at, baseline_id,
):
    if not connection.in_transaction:
        raise RuntimeError("Transaction required")

    mode = current_fencing_mode()

    install_mode_schema(connection)

    connection.execute("""
        INSERT INTO manual_fencing_mode_bindings
        VALUES (?, ?, ?, ?, ?)
    """, (
        event_id, incident_id, lock_acquired_at,
        baseline_id, mode,
    ))

    return mode


def require_fencing_mode(
    *, connection, event_id, incident_id,
    lock_acquired_at, baseline_id,
):
    mode = current_fencing_mode()

    rows = connection.execute("""
        SELECT incident_id, lock_acquired_at,
               baseline_id, mode
        FROM manual_fencing_mode_bindings
        WHERE event_id = ?
    """, (event_id,)).fetchall()

    expected = (
        incident_id, lock_acquired_at,
        baseline_id, mode,
    )

    if [tuple(row) for row in rows] == [expected]:
        return mode

    # Retry bindings do not grant execution authority.
    # The original binding must remain present.
    if len(rows) != 1:
        raise PermissionError("FENCING_MODE_BINDING_MISMATCH")

    original = tuple(rows[0])

    if (
        original[0] != incident_id
        or original[2] != baseline_id
        or original[3] != mode
        or original[1] == lock_acquired_at
    ):
        raise PermissionError("FENCING_MODE_BINDING_MISMATCH")

    tables = {
        row[0]
        for row in connection.execute("""
            SELECT name
            FROM main.sqlite_master
            WHERE type = 'table'
        """)
    }

    required = {
        "recovery_retry_approvals",
        "recovery_retry_consumptions",
        "recovery_retry_generations",
        "recovery_retry_fencing_bindings",
    }

    if not required.issubset(tables):
        raise PermissionError("RETRY_MODE_BINDING_UNAVAILABLE")

    retry = connection.execute("""
        SELECT b.incident_id,
               b.lock_acquired_at,
               b.baseline_id,
               b.mode
        FROM main.recovery_retry_fencing_bindings b
        JOIN main.recovery_retry_generations g
          ON g.approval_id = b.approval_id
         AND g.event_id = b.event_id
         AND g.incident_id = b.incident_id
         AND g.new_lock_acquired_at = b.lock_acquired_at
        JOIN main.recovery_retry_consumptions c
          ON c.approval_id = g.approval_id
         AND c.new_attempt_id = g.new_attempt_id
        JOIN main.recovery_retry_approvals a
          ON a.approval_id = g.approval_id
         AND a.event_id = g.event_id
         AND a.incident_id = g.incident_id
         AND a.previous_operation_id = c.previous_operation_id
         AND a.previous_lock_acquired_at =
             g.previous_lock_acquired_at
        JOIN main.recovery_execution_locks l
          ON l.event_id = b.event_id
         AND l.acquired_at = b.lock_acquired_at
        JOIN main.recovery_events e
          ON e.event_id = b.event_id
         AND e.incident_id = b.incident_id
        WHERE b.event_id = ?
          AND b.incident_id = ?
          AND b.lock_acquired_at = ?
          AND g.previous_lock_acquired_at = ?
          AND l.lock_name = 'GLOBAL_RECOVERY'
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
          AND e.status IN ('HOLD', 'RECOVERING')
    """, (
        event_id,
        incident_id,
        lock_acquired_at,
        original[1],
    )).fetchall()

    if [tuple(row) for row in retry] != [expected]:
        raise PermissionError("RETRY_MODE_BINDING_MISMATCH")

    return mode
