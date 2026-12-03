from datetime import datetime, timezone

from app.db.recovery_retry_approval_repository import (
    require_transaction,
    load_retry_approval,
)


def record_retry_attestation_in_transaction(
    *,
    connection,
    process_lock,
    approval_id,
    confirmations,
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

    required = {
        "write_block_confirmed",
        "replacement_prevention_confirmed",
        "alternative_compute_isolated",
        "continued_fencing_confirmed",
    }

    if (
        type(confirmations) is not dict
        or set(confirmations) != required
        or any(
            value is not True
            for value in confirmations.values()
        )
    ):
        raise PermissionError(
            "Explicit fencing confirmations required"
        )

    rows = connection.execute("""
        SELECT b.event_id,
               b.incident_id,
               b.lock_acquired_at,
               b.baseline_id,
               b.mode
        FROM main.recovery_retry_fencing_bindings b
        JOIN main.recovery_retry_generations g
          ON g.approval_id = b.approval_id
         AND g.event_id = b.event_id
         AND g.incident_id = b.incident_id
         AND g.new_lock_acquired_at =
             b.lock_acquired_at
        JOIN main.recovery_execution_locks l
          ON l.event_id = b.event_id
         AND l.acquired_at = b.lock_acquired_at
        JOIN main.recovery_events e
          ON e.event_id = b.event_id
         AND e.incident_id = b.incident_id
        WHERE b.approval_id = ?
          AND l.lock_name = 'GLOBAL_RECOVERY'
          AND e.status = 'HOLD'
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
    """, (approval_id,)).fetchall()

    if len(rows) != 1:
        raise PermissionError(
            "Active retry generation required"
        )

    row = tuple(rows[0])

    if (
        row[0] != approval.event_id
        or row[1] != approval.incident_id
        or row[4] != "AWS_COMPUTE"
    ):
        raise PermissionError(
            "Retry attestation identity mismatch"
        )

    confirmed_at = datetime.now(
        timezone.utc
    ).isoformat()

    connection.execute(
        "SAVEPOINT retry_attestation"
    )

    try:
        connection.execute("""
            INSERT INTO
            main.administrator_fencing_confirmations (
                event_id,
                incident_id,
                lock_acquired_at,
                baseline_id,
                fencing_mode,
                confirmed_at,
                authority
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            *row,
            confirmed_at,
            "ADMINISTRATOR_ATTESTATION",
        ))

        connection.execute("""
            INSERT INTO
            main.administrator_persistent_fencing_attestations (
                event_id,
                incident_id,
                lock_acquired_at,
                baseline_id,
                fencing_mode,
                confirmed_at,
                authority,
                write_block_confirmed,
                replacement_prevention_confirmed,
                alternative_compute_isolated,
                continued_fencing_confirmed,
                independently_verified
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            *row,
            confirmed_at,
            "ADMINISTRATOR_ATTESTATION",
            1, 1, 1, 1, 0,
        ))

        process_lock.assert_owned()

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        connection.execute(
            "RELEASE SAVEPOINT retry_attestation"
        )

    except BaseException:
        connection.execute(
            "ROLLBACK TO SAVEPOINT retry_attestation"
        )

        connection.execute(
            "RELEASE SAVEPOINT retry_attestation"
        )

        raise

    return {
        "attestation_recorded": True,
        "independently_verified": False,
        "transaction_committed": False,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
