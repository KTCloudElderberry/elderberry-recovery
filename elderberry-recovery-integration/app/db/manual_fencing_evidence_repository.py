"""Persistent manual fencing observations without execution authority."""

import json

from app.db.postgres_lineage_repository import (
    PostgresLineageBaseline,
    PostgresLineageRepository,
)
import sqlite3
from datetime import datetime, timezone
from uuid import uuid4

from app.services.manual_fencing_readiness import (
    ManualFencingReadiness,
)


def record_manual_fencing_observation(
    connection,
    *,
    event_id,
    incident_id,
    baseline,
    assessment,
    process_lock,
    participate_in_transaction=False,
):
    if not isinstance(connection, sqlite3.Connection):
        raise TypeError("SQLite connection required")

    if not isinstance(assessment, ManualFencingReadiness):
        raise TypeError("Invalid fencing assessment")

    if not event_id or not incident_id:
        raise ValueError("Incident identity required")

    if type(baseline) is not PostgresLineageBaseline:
        raise TypeError("Invalid lineage baseline")

    if not baseline.baseline_id:
        raise ValueError("Lineage baseline required")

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

    elif connection.in_transaction:
        raise RuntimeError("Independent transaction required")

    process_lock.assert_owned()

    repository = PostgresLineageRepository(
        connection=connection,
        process_lock=process_lock,
    )

    persisted = repository.load(
        baseline_id=baseline.baseline_id,
        fencing_target_id=baseline.fencing_target_id,
        cluster_uid=baseline.cluster_uid,
        database_target_id=baseline.database_target_id,
        participate_in_transaction=participate_in_transaction,
    )

    if persisted != baseline:
        raise PermissionError("Persisted lineage baseline mismatch")

    process_lock.assert_owned()

    if participate_in_transaction:
        connection.execute(
            "SAVEPOINT retry_fencing_observation"
        )
    else:
        connection.execute("BEGIN IMMEDIATE")

    try:
        event = connection.execute(
            """
            SELECT event_id, incident_id, incident_status, status
            FROM recovery_events
            WHERE event_id = ? AND incident_id = ?
            """,
            (event_id, incident_id),
        ).fetchone()

        if event is None:
            raise ValueError("Incident not found")

        if event[2] != "OPEN" or event[3] != "HOLD":
            raise ValueError("Incident must remain OPEN and HOLD")

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS manual_fencing_observations (
                evidence_id TEXT PRIMARY KEY,
                event_id TEXT NOT NULL,
                incident_id TEXT NOT NULL,
                baseline_id TEXT NOT NULL,
                target_id TEXT NOT NULL,
                observed_at TEXT NOT NULL,
                evidence_json TEXT NOT NULL,
                FOREIGN KEY(event_id)
                    REFERENCES recovery_events(event_id)
            )
            """
        )

        lock = connection.execute(
            '''
            SELECT event_id, acquired_at
            FROM main.recovery_execution_locks
            WHERE lock_name = 'GLOBAL_RECOVERY'
            '''
        ).fetchall()

        if len(lock) != 1 or lock[0][0] != event_id:
            raise PermissionError("Recovery lock ownership mismatch")

        connection.execute(
            '''
            CREATE TRIGGER IF NOT EXISTS
                manual_fencing_observations_no_update
            BEFORE UPDATE ON manual_fencing_observations
            BEGIN
                SELECT RAISE(ABORT, 'Immutable fencing observation');
            END
            '''
        )

        connection.execute(
            '''
            CREATE TRIGGER IF NOT EXISTS
                manual_fencing_observations_no_delete
            BEFORE DELETE ON manual_fencing_observations
            BEGIN
                SELECT RAISE(ABORT, 'Immutable fencing observation');
            END
            '''
        )

        from app.services.manual_fencing_mode_binding import (
            current_fencing_mode,
        )

        connection.execute("""
            CREATE TRIGGER IF NOT EXISTS
                manual_fencing_observations_no_replace
            BEFORE INSERT ON manual_fencing_observations
            WHEN EXISTS (
                SELECT 1 FROM manual_fencing_observations
                WHERE evidence_id = NEW.evidence_id
            )
            BEGIN
                SELECT RAISE(
                    ABORT, 'Immutable fencing observation'
                );
            END
        """)

        if (
            assessment.aws_checks_complete
            and assessment.historical_wal_satisfied
            and assessment.fencing_mode != current_fencing_mode()
        ):
            raise PermissionError(
                "FENCING_OBSERVATION_MODE_MISMATCH"
            )

        generation = lock[0][1]

        evidence_id = str(uuid4())

        payload = {
            "lock_acquired_at": generation,
            "fencing_mode": assessment.fencing_mode,
            "status": assessment.status,
            "reason": assessment.reason,
            "aws_checks_complete": assessment.aws_checks_complete,
            "historical_wal_satisfied": assessment.historical_wal_satisfied,
            "promotion_authorized": False,
            "execution_authorized": False,
        }

        connection.execute(
            """
            INSERT INTO manual_fencing_observations
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                evidence_id,
                event_id,
                incident_id,
                baseline.baseline_id,
                baseline.fencing_target_id,
                datetime.now(timezone.utc).isoformat(),
                json.dumps(payload, sort_keys=True),
            ),
        )

        process_lock.assert_owned()

        if not connection.in_transaction:
            raise RuntimeError(
                "Observation transaction lost"
            )

        if participate_in_transaction:
            connection.execute(
                "RELEASE SAVEPOINT retry_fencing_observation"
            )
        else:
            connection.commit()

        return evidence_id

    except BaseException:
        if participate_in_transaction:
            connection.execute(
                "ROLLBACK TO SAVEPOINT retry_fencing_observation"
            )
            connection.execute(
                "RELEASE SAVEPOINT retry_fencing_observation"
            )
        else:
            connection.rollback()
        raise
