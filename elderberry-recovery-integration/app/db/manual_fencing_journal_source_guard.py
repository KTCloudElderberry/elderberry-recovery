"""Validate manual fencing evidence against durable source records."""

import json
import sqlite3

from datetime import datetime, timezone

from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)


def assert_manual_fencing_sources(
    *,
    connection,
    process_lock,
    evidence,
):
    if type(connection) is not sqlite3.Connection:
        raise TypeError("SQLite connection required")

    if not connection.in_transaction:
        raise RuntimeError("Active transaction required")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise RuntimeError("Foreign keys required")

    process_lock.assert_owned()

    if type(evidence) is not ManualFencingJournalEvidence:
        raise TypeError("Manual fencing evidence required")

    evidence = ManualFencingJournalEvidence.model_validate(
        evidence.model_dump()
    )

    operation = evidence.operation

    now = datetime.now(timezone.utc)

    if not (
        evidence.recorded_at <= now
        and 0 <= (
            now - evidence.observed_at
        ).total_seconds() <= 30
    ):
        raise PermissionError("FENCING_EVIDENCE_STALE")

    binding_query = _generation_binding_query(connection)

    rows = connection.execute(f"""
        SELECT
            a.confirmed_at,
            a.authority,
            a.write_block_confirmed,
            a.replacement_prevention_confirmed,
            a.alternative_compute_isolated,
            a.continued_fencing_confirmed,
            a.independently_verified,
            c.fencing_mode,
            a.fencing_mode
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
        JOIN ({binding_query}) b
          ON b.event_id = a.event_id
         AND b.incident_id = a.incident_id
         AND b.lock_acquired_at = a.lock_acquired_at
         AND b.baseline_id = a.baseline_id
        WHERE a.event_id = ?
          AND a.incident_id = ?
          AND a.baseline_id = ?
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
          AND e.status IN ('HOLD', 'VALIDATING')
          AND l.lock_name = 'GLOBAL_RECOVERY'
          AND a.lock_acquired_at = ?
    """, (
        operation.event_id,
        operation.incident_id,
        evidence.baseline_id,
        operation.lock_acquired_at.isoformat(),
    )).fetchall()

    if len(rows) != 1:
        raise PermissionError(
            "DURABLE_ADMINISTRATOR_ATTESTATION_REQUIRED"
        )

    row = rows[0]

    from app.services.manual_fencing_mode_binding import (
        require_fencing_mode,
    )

    bound_mode = require_fencing_mode(
        connection=connection,
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        lock_acquired_at=operation.lock_acquired_at.isoformat(),
        baseline_id=evidence.baseline_id,
    )

    if (
        datetime.fromisoformat(row[0])
            != evidence.confirmed_at
        or row[1] != "ADMINISTRATOR_ATTESTATION"
        or tuple(row[2:7]) != (1, 1, 1, 1, 0)
        or tuple(row[7:9]) != (bound_mode, bound_mode)
    ):
        raise PermissionError(
            "ADMINISTRATOR_ATTESTATION_MISMATCH"
        )

    targets = connection.execute("""
        SELECT fencing_target_id
        FROM main.recovery_postgres_lineage_baselines
        WHERE baseline_id = ?
    """, (evidence.baseline_id,)).fetchall()

    if (
        len(targets) != 1
        or type(targets[0][0]) is not str
        or not targets[0][0].strip()
    ):
        raise PermissionError(
            "FENCING_TARGET_BASELINE_UNAVAILABLE"
        )

    expected_target = targets[0][0]

    observations = connection.execute("""
        SELECT evidence_id, observed_at, evidence_json,
               target_id
        FROM main.manual_fencing_observations
        WHERE event_id = ?
          AND incident_id = ?
          AND baseline_id = ?
    """, (
        operation.event_id,
        operation.incident_id,
        evidence.baseline_id,
    )).fetchall()

    if not observations:
        raise PermissionError("FENCING_OBSERVATION_REQUIRED")

    ordered = sorted(
        observations,
        key=lambda item: datetime.fromisoformat(item[1]),
        reverse=True,
    )

    latest = ordered[0]

    if (
        len(ordered) > 1
        and datetime.fromisoformat(ordered[1][1])
            == datetime.fromisoformat(latest[1])
    ):
        raise PermissionError("AMBIGUOUS_FENCING_OBSERVATION")

    if (
        latest[0] != evidence.evidence_id
        or datetime.fromisoformat(latest[1])
            != evidence.observed_at
    ):
        raise PermissionError("FENCING_OBSERVATION_CHANGED")

    if latest[3] != expected_target:
        raise PermissionError(
            "FENCING_TARGET_MISMATCH"
        )

    payload = json.loads(latest[2])

    _require_observation_generation(
        connection,
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        baseline_id=evidence.baseline_id,
        generation=operation.lock_acquired_at.isoformat(),
        observed_at=latest[1],
        payload=payload,
    )

    from app.services.manual_fencing_mode_binding import (
        current_fencing_mode,
        require_fencing_mode,
    )

    require_fencing_mode(
        connection=connection,
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        lock_acquired_at=operation.lock_acquired_at.isoformat(),
        baseline_id=evidence.baseline_id,
    )

    if (
        type(payload) is not dict
        or payload.get("fencing_mode")
            != current_fencing_mode()
    ):
        raise PermissionError(
            "FENCING_OBSERVATION_MODE_MISMATCH"
        )

    if (
        type(payload) is not dict
        or payload.get("status") != "UNKNOWN"
        or payload.get("aws_checks_complete") is not True
        or payload.get("historical_wal_satisfied") is not True
        or payload.get("promotion_authorized") is not False
        or payload.get("execution_authorized") is not False
    ):
        raise PermissionError(
            "FENCING_OBSERVATION_CONDITIONS_UNSATISFIED"
        )

    process_lock.assert_owned()

    if not connection.in_transaction:
        raise RuntimeError("Transaction lost")


def _generation_binding_query(connection):
    query = """
        SELECT event_id, incident_id,
               lock_acquired_at, baseline_id
        FROM main.manual_fencing_baseline_bindings
    """

    table = connection.execute("""
        SELECT type
        FROM main.sqlite_master
        WHERE name = 'recovery_retry_fencing_bindings'
    """).fetchone()

    if table is not None:
        if table[0] != "table":
            raise PermissionError(
                "Invalid retry binding schema"
            )

        query += """
            UNION ALL
            SELECT event_id, incident_id,
                   lock_acquired_at, baseline_id
            FROM main.recovery_retry_fencing_bindings
        """

    return query


def _require_observation_generation(
    connection, *,
    event_id,
    incident_id,
    baseline_id,
    generation,
    observed_at,
    payload,
):
    import json
    from datetime import datetime

    if type(payload) is str:
        payload = json.loads(payload)

    if type(payload) is not dict:
        raise PermissionError(
            "Invalid observation payload"
        )

    original = connection.execute("""
        SELECT lock_acquired_at
        FROM main.manual_fencing_baseline_bindings
        WHERE event_id = ?
          AND incident_id = ?
          AND baseline_id = ?
    """, (
        event_id,
        incident_id,
        baseline_id,
    )).fetchall()

    if len(original) != 1:
        raise PermissionError(
            "Original baseline binding unavailable"
        )

    if generation == original[0][0]:
        if (
            "lock_acquired_at" in payload
            and payload["lock_acquired_at"] != generation
        ):
            raise PermissionError(
                "Observation generation mismatch"
            )
        return

    if payload.get("lock_acquired_at") != generation:
        raise PermissionError(
            "Retry observation generation mismatch"
        )

    observed = datetime.fromisoformat(observed_at)
    acquired = datetime.fromisoformat(generation)

    if observed.tzinfo is None or acquired.tzinfo is None:
        raise PermissionError(
            "Observation timezone required"
        )

    if observed < acquired:
        raise PermissionError(
            "Observation predates retry generation"
        )
