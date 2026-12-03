from app.db.manual_fencing_evidence_repository import (
    record_manual_fencing_observation,
)


def record_retry_observation_in_transaction(
    *,
    connection,
    process_lock,
    approval_id,
    baseline,
    assessment,
):
    """Record evidence bound to the current retry generation."""

    process_lock.assert_owned()

    if not connection.in_transaction:
        raise RuntimeError("Active transaction required")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PermissionError("Foreign keys required")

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
         AND g.new_lock_acquired_at = b.lock_acquired_at
        JOIN main.recovery_execution_locks l
          ON l.event_id = b.event_id
         AND l.acquired_at = b.lock_acquired_at
         AND l.lock_name = 'GLOBAL_RECOVERY'
        JOIN main.recovery_events e
          ON e.event_id = b.event_id
         AND e.incident_id = b.incident_id
        WHERE b.approval_id = ?
          AND e.status = 'HOLD'
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
    """, (approval_id,)).fetchall()

    if len(rows) != 1:
        raise PermissionError(
            "Retry generation context mismatch"
        )

    event_id, incident_id, generation, baseline_id, mode = rows[0]

    if mode != "AWS_COMPUTE":
        raise PermissionError("Unsupported retry fencing mode")

    if baseline.baseline_id != baseline_id:
        raise PermissionError("Retry baseline mismatch")

    attestation = connection.execute("""
        SELECT write_block_confirmed,
               replacement_prevention_confirmed,
               alternative_compute_isolated,
               continued_fencing_confirmed,
               independently_verified
        FROM main.administrator_persistent_fencing_attestations
        WHERE event_id = ?
          AND incident_id = ?
          AND lock_acquired_at = ?
          AND baseline_id = ?
          AND fencing_mode = ?
          AND authority = 'ADMINISTRATOR_ATTESTATION'
    """, (
        event_id,
        incident_id,
        generation,
        baseline_id,
        mode,
    )).fetchall()

    if [tuple(row) for row in attestation] != [
        (1, 1, 1, 1, 0)
    ]:
        raise PermissionError(
            "Current generation attestation required"
        )

    evidence_id = record_manual_fencing_observation(
        connection,
        event_id=event_id,
        incident_id=incident_id,
        baseline=baseline,
        assessment=assessment,
        process_lock=process_lock,
        participate_in_transaction=True,
    )

    process_lock.assert_owned()

    if not connection.in_transaction:
        raise RuntimeError("Observation transaction lost")

    return {
        "approval_id": approval_id,
        "event_id": event_id,
        "incident_id": incident_id,
        "lock_acquired_at": generation,
        "baseline_id": baseline_id,
        "evidence_id": evidence_id,
        "observation_recorded": True,
        "transaction_committed": False,
        "independently_verified": False,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
