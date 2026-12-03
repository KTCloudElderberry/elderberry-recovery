import json
import sqlite3
from unittest.mock import Mock

import pytest

from app.services.persistent_fencing_interlock import (
    inspect_persistent_fencing_evidence,
)


@pytest.fixture
def context(monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_MANUAL_FENCING_MODE",
        "AWS_COMPUTE",
    )
    connection = sqlite3.connect(":memory:")
    connection.execute("PRAGMA foreign_keys=ON")

    connection.executescript("""
        CREATE TABLE recovery_events (
            event_id TEXT PRIMARY KEY,
            incident_id TEXT NOT NULL,
            incident_status TEXT NOT NULL,
            failure_type TEXT NOT NULL
        );

        CREATE TABLE recovery_execution_locks (
            lock_name TEXT PRIMARY KEY,
            event_id TEXT NOT NULL,
            acquired_at TEXT NOT NULL
        );

        CREATE TABLE manual_fencing_baseline_bindings (
            event_id TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            lock_acquired_at TEXT NOT NULL,
            baseline_id TEXT NOT NULL
        );

        CREATE TABLE manual_fencing_observations (
            evidence_id TEXT PRIMARY KEY,
            event_id TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            baseline_id TEXT NOT NULL,
            evidence_json TEXT NOT NULL,
            observed_at TEXT NOT NULL
        );
    """)

    connection.execute("""
        INSERT INTO recovery_events
        VALUES ('event-1', 'incident-1', 'OPEN', 'SITE_OUTAGE')
    """)

    connection.execute("""
        INSERT INTO recovery_execution_locks
        VALUES ('GLOBAL_RECOVERY', 'event-1', 'lock-time-1')
    """)

    connection.execute("""
        INSERT INTO manual_fencing_baseline_bindings
        VALUES (
            'event-1', 'incident-1',
            'lock-time-1', 'baseline-1'
        )
    """)

    from app.services.manual_fencing_mode_binding import (
        bind_fencing_mode,
    )

    bind_fencing_mode(
        connection=connection,
        event_id="event-1",
        incident_id="incident-1",
        lock_acquired_at="lock-time-1",
        baseline_id="baseline-1",
    )

    payload = {
        "fencing_mode": "AWS_COMPUTE",
        "status": "UNKNOWN",
        "aws_checks_complete": True,
        "historical_wal_satisfied": True,
        "promotion_authorized": False,
        "execution_authorized": False,
    }

    connection.execute("""
        INSERT INTO manual_fencing_observations
        VALUES (
            'evidence-1',
            'event-1',
            'incident-1',
            'baseline-1',
            ?,
            '2026-11-30T06:00:00+00:00'
        )
    """, (json.dumps(payload),))

    connection.commit()

    lock = Mock(spec_set=["assert_owned"])

    try:
        yield connection, lock, payload
    finally:
        connection.close()


def inspect(context, **overrides):
    connection, lock, _ = context

    arguments = {
        "connection": connection,
        "process_lock": lock,
        "event_id": "event-1",
        "incident_id": "incident-1",
    }

    arguments.update(overrides)

    return inspect_persistent_fencing_evidence(
        **arguments
    )


def test_valid_historical_evidence(context):
    connection, lock, _ = context

    result = inspect(context)

    assert result["evidence_id"] == "evidence-1"
    assert result["baseline_id"] == "baseline-1"
    assert result["historical_conditions_satisfied"] is True
    assert result["persistent_fencing_verified"] is False
    assert result["execution_authorized"] is False

    assert lock.assert_owned.call_count == 2
    assert not connection.in_transaction


@pytest.mark.parametrize("overrides", [
    {"event_id": "wrong-event"},
    {"incident_id": "wrong-incident"},
])
def test_identity_mismatch(context, overrides):
    with pytest.raises(PermissionError):
        inspect(context, **overrides)


def test_event_deletion_blocked_by_fencing_binding(context):
    connection, _, _ = context

    before = tuple(connection.iterdump())

    with pytest.raises(
        sqlite3.IntegrityError,
        match="FOREIGN KEY constraint failed",
    ):
        connection.execute("DELETE FROM recovery_events")

    connection.rollback()

    assert tuple(connection.iterdump()) == before

    result = inspect(context)

    assert result["historical_conditions_satisfied"] is True
    assert result["execution_authorized"] is False


@pytest.mark.parametrize("statement", [
    "DELETE FROM recovery_execution_locks",
    "DELETE FROM manual_fencing_baseline_bindings",
    "DELETE FROM manual_fencing_observations",
    """
    UPDATE recovery_events
    SET incident_status='CLOSED'
    """,
    """
    UPDATE recovery_events
    SET failure_type='OTHER_FAILURE'
    """,
    """
    UPDATE recovery_execution_locks
    SET lock_name='WRONG_LOCK'
    """,
    """
    UPDATE recovery_execution_locks
    SET acquired_at='new-lock-time'
    """,
    """
    UPDATE manual_fencing_baseline_bindings
    SET baseline_id='wrong-baseline'
    """,
])
def test_invalid_durable_context(context, statement):
    connection, _, _ = context

    connection.execute(statement)
    connection.commit()

    with pytest.raises(PermissionError):
        inspect(context)


@pytest.mark.parametrize("field,value", [
    ("status", "VERIFIED"),
    ("fencing_mode", "CNPG_DATABASE"),
    ("fencing_mode", None),
    ("fencing_mode", "INVALID"),
    ("aws_checks_complete", False),
    ("aws_checks_complete", 1),
    ("historical_wal_satisfied", False),
    ("historical_wal_satisfied", "true"),
    ("promotion_authorized", True),
    ("promotion_authorized", 0),
    ("execution_authorized", True),
    ("execution_authorized", None),
])
def test_invalid_evidence_payload(context, field, value):
    connection, _, payload = context

    payload[field] = value

    connection.execute("""
        UPDATE manual_fencing_observations
        SET evidence_json=?
    """, (json.dumps(payload),))

    connection.commit()

    with pytest.raises(PermissionError):
        inspect(context)


def test_foreign_keys_disabled(context):
    connection, _, _ = context

    connection.execute("PRAGMA foreign_keys=OFF")

    with pytest.raises(PermissionError):
        inspect(context)


def test_active_transaction(context):
    connection, _, _ = context

    connection.execute("BEGIN")

    with pytest.raises(RuntimeError):
        inspect(context)

    connection.rollback()


def test_process_lock_not_owned(context):
    _, lock, _ = context

    lock.assert_owned.side_effect = PermissionError(
        "Process lock not owned"
    )

    with pytest.raises(PermissionError):
        inspect(context)


def test_process_lock_lost_during_lookup(context):
    _, lock, _ = context

    lock.assert_owned.side_effect = [
        None,
        PermissionError("Process lock lost"),
    ]

    with pytest.raises(PermissionError):
        inspect(context)

    assert lock.assert_owned.call_count == 2


def test_invalid_json(context):
    connection, _, _ = context

    connection.execute("""
        UPDATE manual_fencing_observations
        SET evidence_json='invalid-json'
    """)

    connection.commit()

    with pytest.raises(ValueError):
        inspect(context)


def test_latest_negative_evidence_blocks(context):
    connection, _, payload = context

    payload["aws_checks_complete"] = False

    connection.execute("""
        INSERT INTO manual_fencing_observations
        VALUES (
            'evidence-2',
            'event-1',
            'incident-1',
            'baseline-1',
            ?,
            '2026-11-30T06:01:00+00:00'
        )
    """, (json.dumps(payload),))

    connection.commit()

    with pytest.raises(PermissionError):
        inspect(context)


def test_lookup_does_not_modify_database(context):
    connection, _, _ = context

    before = tuple(connection.iterdump())
    changes_before = connection.total_changes

    inspect(context)

    after = tuple(connection.iterdump())

    assert before == after
    assert connection.total_changes == changes_before
    assert not connection.in_transaction
