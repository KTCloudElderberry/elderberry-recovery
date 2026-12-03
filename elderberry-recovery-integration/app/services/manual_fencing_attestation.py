"""Read-only administrator persistent fencing evidence."""

import sqlite3
from datetime import datetime, timezone


def load_persistent_fencing_attestation(
    *,
    connection,
    process_lock,
    event_id,
    incident_id, participate_in_transaction=False,
):
    if type(connection) is not sqlite3.Connection:
        raise TypeError("SQLite connection required")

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
        raise RuntimeError("Unexpected transaction")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise RuntimeError("Foreign keys required")

    process_lock.assert_owned()

    exists = connection.execute("""
        SELECT COUNT(*)
        FROM main.sqlite_master
        WHERE type = 'table'
          AND name = 'administrator_persistent_fencing_attestations'
    """).fetchone()[0]

    if exists != 1:
        return None

    baseline_binding_query = """
        SELECT event_id, incident_id,
               lock_acquired_at, baseline_id
        FROM main.manual_fencing_baseline_bindings
    """

    retry_table = connection.execute("""
        SELECT type
        FROM main.sqlite_master
        WHERE name = 'recovery_retry_fencing_bindings'
    """).fetchone()

    if retry_table is not None:
        if retry_table[0] != "table":
            raise PermissionError(
                "Invalid retry binding schema"
            )

        baseline_binding_query += """
            UNION ALL
            SELECT event_id, incident_id,
                   lock_acquired_at, baseline_id
            FROM main.recovery_retry_fencing_bindings
        """

    rows = connection.execute(f"""
        SELECT
            a.baseline_id,
            a.confirmed_at,
            a.authority,
            a.write_block_confirmed,
            a.replacement_prevention_confirmed,
            a.alternative_compute_isolated,
            a.continued_fencing_confirmed,
            a.independently_verified,
            a.lock_acquired_at,
            a.fencing_mode,
            c.fencing_mode
        FROM main.administrator_persistent_fencing_attestations a
        JOIN main.administrator_fencing_confirmations c
          ON c.event_id = a.event_id
         AND c.incident_id = a.incident_id
         AND c.lock_acquired_at = a.lock_acquired_at
         AND c.baseline_id = a.baseline_id
         AND c.confirmed_at = a.confirmed_at
         AND c.authority = a.authority
        JOIN main.recovery_events e
          ON e.event_id = a.event_id
         AND e.incident_id = a.incident_id
        JOIN main.recovery_execution_locks l
          ON l.event_id = a.event_id
         AND l.acquired_at = a.lock_acquired_at
        JOIN (
            {baseline_binding_query}
        ) b
          ON b.event_id = a.event_id
         AND b.incident_id = a.incident_id
         AND b.lock_acquired_at = a.lock_acquired_at
         AND b.baseline_id = a.baseline_id
        WHERE a.event_id = ?
          AND a.incident_id = ?
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
          AND e.status IN (
              'HOLD', 'VALIDATING',
              'RECOVERING', 'VERIFYING'
          )
          AND l.lock_name = 'GLOBAL_RECOVERY'
    """, (event_id, incident_id)).fetchall()

    process_lock.assert_owned()

    if len(rows) != 1:
        return None

    row = rows[0]

    if row[2] != "ADMINISTRATOR_ATTESTATION":
        return None

    from app.services.manual_fencing_mode_binding import (
        require_fencing_mode,
    )

    try:
        bound_mode = require_fencing_mode(
            connection=connection,
            event_id=event_id,
            incident_id=incident_id,
            lock_acquired_at=row[8],
            baseline_id=row[0],
        )
    except Exception:
        return None

    if row[9] != bound_mode or row[10] != bound_mode:
        return None

    if row[3:8] != (1, 1, 1, 1, 0):
        return None

    try:
        confirmed = datetime.fromisoformat(row[1])
        locked = datetime.fromisoformat(row[8])

        if not (
            locked <= confirmed <= datetime.now(timezone.utc)
        ):
            return None

    except (TypeError, ValueError):
        return None

    process_lock.assert_owned()

    return {
        "baseline_id": row[0],
        "confirmed_at": row[1],
        "fencing_mode": row[9],
        "authority": row[2],
        "write_block_confirmed": True,
        "replacement_prevention_confirmed": True,
        "alternative_compute_isolated": True,
        "continued_fencing_confirmed": True,
        "independently_verified": False,
    }
