import json
import sqlite3

import pytest

from test_postgres_lineage_repository import (
    context,
    observations,
    record,
)

from app.db.manual_fencing_evidence_repository import (
    record_manual_fencing_observation,
)

from app.services.manual_fencing_readiness import (
    ManualFencingReadiness,
)


def prepare(context, observations):
    baseline = record(context, observations)
    _, connection, lock, _ = context

    connection.execute("""
        CREATE TABLE recovery_events (
            event_id TEXT PRIMARY KEY,
            incident_id TEXT NOT NULL,
            incident_status TEXT NOT NULL,
            status TEXT NOT NULL
        )
    """)

    connection.execute("""
        CREATE TABLE recovery_execution_locks (
            lock_name TEXT PRIMARY KEY,
            event_id TEXT NOT NULL UNIQUE,
            acquired_at TEXT NOT NULL,
            FOREIGN KEY(event_id)
                REFERENCES recovery_events(event_id)
        )
    """)

    connection.execute("""
        INSERT INTO recovery_events
        VALUES ('event-1', 'incident-1', 'OPEN', 'HOLD')
    """)

    connection.execute("""
        INSERT INTO recovery_execution_locks
        VALUES (
            'GLOBAL_RECOVERY',
            'event-1',
            '2026-01-01T00:00:00+00:00'
        )
    """)

    connection.commit()

    return connection, {
        "event_id": "event-1",
        "incident_id": "incident-1",
        "baseline": baseline,
        "process_lock": lock,
        "assessment": ManualFencingReadiness(
            "UNKNOWN",
            "Durable fencing and recovery policy required",
            aws_checks_complete=True,
            historical_wal_satisfied=True,
            fencing_mode="AWS_COMPUTE",
        ),
    }


def test_persist_observation(context, observations):
    connection, arguments = prepare(context, observations)

    evidence_id = record_manual_fencing_observation(
        connection, **arguments
    )

    row = connection.execute("""
        SELECT baseline_id, evidence_json
        FROM manual_fencing_observations
        WHERE evidence_id = ?
    """, (evidence_id,)).fetchone()

    assert row[0] == arguments["baseline"].baseline_id

    payload = json.loads(row[1])

    assert payload["aws_checks_complete"] is True
    assert payload["historical_wal_satisfied"] is True
    assert payload["fencing_mode"] == "AWS_COMPUTE"
    assert payload["lock_acquired_at"] == (
        "2026-01-01T00:00:00+00:00"
    )
    assert payload["promotion_authorized"] is False
    assert payload["execution_authorized"] is False
    assert not connection.in_transaction


@pytest.mark.parametrize("statement", [
    "UPDATE manual_fencing_observations SET evidence_json='{}'",
    "DELETE FROM manual_fencing_observations",
])
def test_immutable_observation(context, observations, statement):
    connection, arguments = prepare(context, observations)

    record_manual_fencing_observation(
        connection, **arguments
    )

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute(statement)

    connection.rollback()


def test_missing_lock(context, observations):
    connection, arguments = prepare(context, observations)

    connection.execute("DELETE FROM recovery_execution_locks")
    connection.commit()

    with pytest.raises(PermissionError):
        record_manual_fencing_observation(
            connection, **arguments
        )

    assert not connection.in_transaction


def test_closed_incident(context, observations):
    connection, arguments = prepare(context, observations)

    connection.execute("""
        UPDATE recovery_events SET incident_status='CLOSED'
    """)
    connection.commit()

    with pytest.raises(ValueError):
        record_manual_fencing_observation(
            connection, **arguments
        )

    assert not connection.in_transaction
