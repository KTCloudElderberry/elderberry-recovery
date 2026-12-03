import json
import sqlite3

import pytest

from unittest.mock import Mock

from app.db.manual_fencing_journal_repository import (
    ManualFencingJournalRepository,
)

from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)

from test_manual_fencing_journal import payload


@pytest.fixture
def context(payload):
    evidence = ManualFencingJournalEvidence(**payload)

    operation = evidence.operation

    connection = sqlite3.connect(":memory:")
    connection.execute("PRAGMA foreign_keys=ON")

    connection.executescript("""
        CREATE TABLE recovery_events (
            event_id TEXT PRIMARY KEY,
            incident_id TEXT,
            incident_status TEXT,
            failure_type TEXT,
            status TEXT
        );

        CREATE TABLE recovery_execution_locks (
            event_id TEXT,
            lock_name TEXT,
            acquired_at TEXT
        );

        CREATE TABLE manual_fencing_baseline_bindings (
            event_id TEXT,
            incident_id TEXT,
            lock_acquired_at TEXT,
            baseline_id TEXT
        );
    """)

    connection.execute("""
        INSERT INTO recovery_events
        VALUES (?, ?, 'OPEN', 'SITE_OUTAGE', 'HOLD')
    """, (
        operation.event_id,
        operation.incident_id,
    ))

    connection.execute("""
        INSERT INTO recovery_execution_locks
        VALUES (?, 'GLOBAL_RECOVERY', ?)
    """, (
        operation.event_id,
        operation.lock_acquired_at.isoformat(),
    ))

    connection.execute("""
        INSERT INTO manual_fencing_baseline_bindings
        VALUES (?, ?, ?, ?)
    """, (
        operation.event_id,
        operation.incident_id,
        operation.lock_acquired_at.isoformat(),
        evidence.baseline_id,
    ))

    connection.commit()

    lock = Mock(spec=["assert_owned"])

    repository = ManualFencingJournalRepository(
        connection=connection,
        process_lock=lock,
    )

    connection.execute("BEGIN IMMEDIATE")
    repository.install_schema()
    connection.commit()

    connection.executescript("""
        CREATE TABLE administrator_fencing_confirmations (
            event_id TEXT,
            incident_id TEXT,
            lock_acquired_at TEXT,
            baseline_id TEXT,
            fencing_mode TEXT NOT NULL,
            confirmed_at TEXT,
            authority TEXT
        );

        CREATE TABLE administrator_persistent_fencing_attestations (
            event_id TEXT,
            incident_id TEXT,
            lock_acquired_at TEXT,
            baseline_id TEXT,
            fencing_mode TEXT NOT NULL,
            confirmed_at TEXT,
            authority TEXT,
            write_block_confirmed INTEGER,
            replacement_prevention_confirmed INTEGER,
            alternative_compute_isolated INTEGER,
            continued_fencing_confirmed INTEGER,
            independently_verified INTEGER
        );

        CREATE TABLE recovery_postgres_lineage_baselines (
            baseline_id TEXT PRIMARY KEY,
            fencing_target_id TEXT NOT NULL
        );

        CREATE TABLE manual_fencing_observations (
            evidence_id TEXT PRIMARY KEY,
            event_id TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            baseline_id TEXT NOT NULL,
            target_id TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            evidence_json TEXT NOT NULL,
            FOREIGN KEY(event_id)
                REFERENCES recovery_events(event_id)
        );
    """)

    values = (
        operation.event_id,
        operation.incident_id,
        operation.lock_acquired_at.isoformat(),
        evidence.baseline_id,
        "AWS_COMPUTE",
        evidence.confirmed_at.isoformat(),
        "ADMINISTRATOR_ATTESTATION",
    )

    connection.execute("""
        INSERT INTO administrator_fencing_confirmations
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, values)

    connection.execute("""
        INSERT INTO administrator_persistent_fencing_attestations
        VALUES (?, ?, ?, ?, ?, ?, ?, 1, 1, 1, 1, 0)
    """, values)

    connection.execute("""
        INSERT INTO recovery_postgres_lineage_baselines
        VALUES (?, ?)
    """, (
        evidence.baseline_id,
        "test-fencing-target",
    ))

    from app.services.manual_fencing_mode_binding import (
        bind_fencing_mode,
    )

    bind_fencing_mode(
        connection=connection,
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        lock_acquired_at=operation.lock_acquired_at.isoformat(),
        baseline_id=evidence.baseline_id,
    )

    observation = {
        "fencing_mode": "AWS_COMPUTE",
        "status": "UNKNOWN",
        "aws_checks_complete": True,
        "historical_wal_satisfied": True,
        "promotion_authorized": False,
        "execution_authorized": False,
    }

    connection.execute("""
        INSERT INTO manual_fencing_observations
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, (
        evidence.evidence_id,
        operation.event_id,
        operation.incident_id,
        evidence.baseline_id,
        "test-fencing-target",
        evidence.observed_at.isoformat(),
        json.dumps(observation),
    ))

    connection.commit()


    yield connection, repository, evidence, lock

    connection.close()


def store(context):
    connection, repository, evidence, _ = context

    connection.execute("BEGIN IMMEDIATE")

    result = repository._record_in_transaction(
        evidence=evidence
    )

    connection.commit()

    return result


def test_durable_roundtrip(context):
    _, repository, evidence, _ = context

    assert store(context) == evidence

    assert repository.load(
        evidence.operation.operation_id
    ) == evidence


def test_transaction_required(context):
    _, repository, evidence, _ = context

    with pytest.raises(RuntimeError):
        repository._record_in_transaction(
            evidence=evidence
        )


def test_rollback(context):
    connection, repository, evidence, _ = context

    connection.execute("BEGIN IMMEDIATE")

    repository._record_in_transaction(
        evidence=evidence
    )

    connection.rollback()

    with pytest.raises(RuntimeError):
        repository.load(
            evidence.operation.operation_id
        )


def test_duplicate_rejected(context):
    connection, repository, evidence, _ = context

    store(context)

    connection.execute("BEGIN IMMEDIATE")

    with pytest.raises(sqlite3.IntegrityError):
        repository._record_in_transaction(
            evidence=evidence
        )

    connection.rollback()


@pytest.mark.parametrize("action", [
    "UPDATE manual_fencing_execution_journal "
    "SET payload_sha256 = 'invalid'",

    "DELETE FROM manual_fencing_execution_journal",
])
def test_immutable(context, action):
    connection, _, _, _ = context

    store(context)

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute(action)

    connection.rollback()


def test_lock_loss(context):
    connection, repository, evidence, lock = context

    lock.assert_owned.side_effect = RuntimeError(
        "Lock lost"
    )

    connection.execute("BEGIN IMMEDIATE")

    with pytest.raises(RuntimeError):
        repository._record_in_transaction(
            evidence=evidence
        )

    connection.rollback()


@pytest.mark.parametrize("statement", [
    "UPDATE recovery_events SET status = 'COMPLETED'",
    "UPDATE recovery_events SET incident_status = 'CLOSED'",
    "UPDATE recovery_events SET incident_id = 'changed'",
    "UPDATE recovery_events SET failure_type = 'OTHER'",
    "DELETE FROM recovery_execution_locks",
    "UPDATE manual_fencing_baseline_bindings "
    "SET baseline_id = 'changed'",
])
def test_invalid_binding(context, statement):
    connection, repository, evidence, _ = context

    connection.execute(statement)
    connection.commit()

    connection.execute("BEGIN IMMEDIATE")

    with pytest.raises(RuntimeError):
        repository._record_in_transaction(
            evidence=evidence
        )

    connection.rollback()


def test_checksum_mismatch(context):
    connection, repository, evidence, _ = context

    store(context)

    connection.execute("""
        DROP TRIGGER manual_fencing_journal_no_update
    """)

    connection.execute("""
        UPDATE manual_fencing_execution_journal
        SET payload_sha256 = 'invalid'
    """)

    connection.commit()

    with pytest.raises(RuntimeError, match="checksum"):
        repository.load(
            evidence.operation.operation_id
        )


def test_identity_mismatch(context):
    connection, repository, evidence, _ = context

    store(context)

    connection.execute("""
        DROP TRIGGER manual_fencing_journal_no_update
    """)

    connection.execute("""
        UPDATE manual_fencing_execution_journal
        SET attempt_id = 'changed'
    """)

    connection.commit()

    with pytest.raises(RuntimeError, match="identity"):
        repository.load(
            evidence.operation.operation_id
        )


@pytest.mark.parametrize("statement", [
    "DELETE FROM administrator_fencing_confirmations",
    "DELETE FROM administrator_persistent_fencing_attestations",
    "DELETE FROM manual_fencing_observations",
    "UPDATE administrator_persistent_fencing_attestations "
    "SET continued_fencing_confirmed = 0",
    "UPDATE manual_fencing_observations "
    "SET evidence_id = 'changed-evidence'",
])
def test_storage_requires_durable_sources(context, statement):
    connection, repository, evidence, _ = context

    connection.execute("BEGIN IMMEDIATE")
    connection.execute(statement)

    with pytest.raises(PermissionError):
        repository._record_in_transaction(
            evidence=evidence
        )

    count = connection.execute("""
        SELECT COUNT(*)
        FROM manual_fencing_execution_journal
    """).fetchone()[0]

    assert count == 0

    connection.rollback()


def test_source_guard_failure_rolls_back(context, monkeypatch):
    from unittest.mock import Mock

    from app.db import manual_fencing_journal_source_guard

    connection, repository, evidence, _ = context

    original = (
        manual_fencing_journal_source_guard
        .assert_manual_fencing_sources
    )

    def reject_after_insert(**kwargs):
        count = connection.execute("""
            SELECT COUNT(*)
            FROM manual_fencing_execution_journal
        """).fetchone()[0]

        if count:
            raise PermissionError("Post-insert source failure")

        return original(**kwargs)

    guard = Mock(side_effect=reject_after_insert)

    monkeypatch.setattr(
        manual_fencing_journal_source_guard,
        "assert_manual_fencing_sources",
        guard,
    )

    connection.execute("BEGIN IMMEDIATE")

    with pytest.raises(
        PermissionError,
        match="Post-insert source failure",
    ):
        repository._record_in_transaction(
            evidence=evidence
        )

    connection.rollback()

    assert guard.call_count == 2

    count = connection.execute("""
        SELECT COUNT(*)
        FROM manual_fencing_execution_journal
    """).fetchone()[0]

    assert count == 0
