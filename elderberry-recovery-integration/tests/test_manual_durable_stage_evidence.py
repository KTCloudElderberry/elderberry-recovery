from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)

from app.db.recovery_stage_evidence_repository import (
    RecoveryStageEvidenceRepository,
)

from test_manual_fencing_journal import payload

from test_manual_fencing_journal_repository import context


@pytest.fixture
def durable_context(context, monkeypatch):
    connection, repository, evidence, lock = context

    connection.execute("BEGIN IMMEDIATE")

    repository._record_in_transaction(
        evidence=evidence,
    )

    connection.commit()

    entry = JournalEntry(
        operation=evidence.operation,
        status=JournalStatus.MANUAL_ATTESTED,
        revision=1,
        recorded_at=datetime.now(timezone.utc),
        reason="Administrator-attested fencing",
    )

    stage_repository = object.__new__(
        RecoveryStageEvidenceRepository
    )

    stage_repository._connection = connection
    stage_repository._process_lock = lock

    def assert_context():
        lock.assert_owned()

        assert connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] == 1

    def assert_transaction():
        assert_context()
        assert connection.in_transaction

    monkeypatch.setattr(
        stage_repository,
        "_assert_context",
        assert_context,
    )

    monkeypatch.setattr(
        stage_repository,
        "_assert_transaction_context",
        assert_transaction,
    )

    monkeypatch.setattr(
        stage_repository,
        "_latest",
        lambda operation_id: entry,
    )

    return (
        connection,
        stage_repository,
        evidence,
        entry,
        lock,
    )


def test_manual_durable_load(durable_context):
    connection, repository, evidence, entry, lock = (
        durable_context
    )

    before = tuple(connection.iterdump())

    assert repository.load(
        entry.operation.operation_id
    ) == evidence

    assert tuple(connection.iterdump()) == before


def test_manual_durable_predecessor(durable_context):
    connection, repository, evidence, entry, lock = (
        durable_context
    )

    assert repository.assert_durable_predecessors(
        predecessors=(entry,),
        evidence=(evidence,),
    ) == (evidence,)


def test_manual_transactional_chain(durable_context):
    connection, repository, evidence, entry, lock = (
        durable_context
    )

    connection.execute("BEGIN IMMEDIATE")

    assert repository._assert_durable_chain_in_transaction(
        predecessors=(entry,),
    ) == (evidence,)

    assert connection.in_transaction

    connection.rollback()


def test_manual_supplied_evidence_mismatch(durable_context):
    connection, repository, evidence, entry, lock = (
        durable_context
    )

    changed = evidence.model_copy(
        update={"evidence_id": "different-evidence"}
    )

    with pytest.raises(RuntimeError):
        repository.assert_durable_predecessors(
            predecessors=(entry,),
            evidence=(changed,),
        )


def test_duplicate_manual_predecessor(durable_context):
    connection, repository, evidence, entry, lock = (
        durable_context
    )

    with pytest.raises(RuntimeError):
        repository.assert_durable_predecessors(
            predecessors=(entry, entry),
            evidence=(evidence, evidence),
        )


def test_closed_incident_rejected(durable_context):
    connection, repository, evidence, entry, lock = (
        durable_context
    )

    connection.execute("""
        UPDATE recovery_events
        SET incident_status='CLOSED'
    """)

    connection.commit()

    with pytest.raises(RuntimeError):
        repository.load(
            entry.operation.operation_id
        )


def test_lost_lock_rejected(durable_context):
    connection, repository, evidence, entry, lock = (
        durable_context
    )

    lock.assert_owned.side_effect = RuntimeError(
        "Process lock lost"
    )

    with pytest.raises(RuntimeError):
        repository.load(
            entry.operation.operation_id
        )
