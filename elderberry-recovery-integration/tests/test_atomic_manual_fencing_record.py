from datetime import datetime, timezone

import pytest

from app.models.primary_fencing import FencingRequest

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)

from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.db.recovery_execution_journal_schema import (
    install_execution_journal_schema,
)

from test_manual_fencing_journal import payload

from test_manual_fencing_journal_repository import context


@pytest.fixture
def atomic_context(context):
    connection, repository, original, lock = context

    old = original.operation

    request = FencingRequest(
        event_id=old.event_id,
        incident_id=old.incident_id,
        operation_id=old.operation_id,
        target_id="test-fencing-target",
        requested_at=old.requested_at,
    )

    operation = build_journal_operation(
        request=request,
        attempt_id=old.attempt_id,
        lock_acquired_at=old.lock_acquired_at,
    )

    data = original.model_dump()
    data["operation"] = operation

    evidence = ManualFencingJournalEvidence.model_validate(
        data
    )

    intent = JournalEntry(
        operation=operation,
        revision=0,
        status=JournalStatus.INTENT_RECORDED,
        recorded_at=datetime.now(timezone.utc),
        reason="Manual fencing intent",
    )

    connection.execute("BEGIN IMMEDIATE")

    install_execution_journal_schema(connection)

    connection.commit()

    journal = RecoveryExecutionJournalRepository(
        connection=connection,
    )

    def record(**overrides):
        arguments = {
            "intent": intent,
            "request_json": request.model_dump_json(),
            "evidence": evidence,
            "process_lock": lock,
        }

        arguments.update(overrides)

        return journal._record_manual_fencing_in_transaction(
            **arguments
        )

    return {
        "connection": connection,
        "repository": repository,
        "journal": journal,
        "intent": intent,
        "request": request,
        "evidence": evidence,
        "lock": lock,
        "record": record,
    }


def dump(db):
    return tuple(db.iterdump())


def test_atomic_manual_record(atomic_context):
    c = atomic_context
    db = c["connection"]

    db.execute("BEGIN IMMEDIATE")

    entry = c["record"]()

    assert entry.status is JournalStatus.MANUAL_ATTESTED
    assert entry.revision == 1

    assert entry.executor is None
    assert entry.verifier is None

    assert db.in_transaction

    db.commit()

    operation_id = entry.operation.operation_id

    assert c["journal"].get_history(
        operation_id
    ) == (c["intent"], entry)

    assert c["repository"].load(
        operation_id
    ) == c["evidence"]

    assert db.execute("""
        SELECT status FROM recovery_events
    """).fetchone()[0] == "HOLD"


def test_caller_rollback(atomic_context):
    c = atomic_context
    db = c["connection"]

    before = dump(db)

    db.execute("BEGIN IMMEDIATE")

    c["record"]()

    db.rollback()

    assert dump(db) == before


def test_transaction_required(atomic_context):
    c = atomic_context
    db = c["connection"]

    before = dump(db)

    with pytest.raises(RuntimeError):
        c["record"]()

    assert dump(db) == before


def test_duplicate_operation_rejected(atomic_context):
    c = atomic_context
    db = c["connection"]

    db.execute("BEGIN IMMEDIATE")

    c["record"]()

    db.commit()

    before = dump(db)

    db.execute("BEGIN IMMEDIATE")

    with pytest.raises(RuntimeError):
        c["record"]()

    assert dump(db) == before

    db.rollback()


def test_wrong_request_rejected(atomic_context):
    c = atomic_context
    db = c["connection"]

    changed = c["request"].model_copy(
        update={"target_id": "wrong-target"}
    )

    before = dump(db)

    db.execute("BEGIN IMMEDIATE")

    with pytest.raises(RuntimeError):
        c["record"](
            request_json=changed.model_dump_json()
        )

    assert dump(db) == before

    db.rollback()


def test_missing_attestation_rejected(atomic_context):
    c = atomic_context
    db = c["connection"]

    db.execute("""
        DELETE FROM
        administrator_persistent_fencing_attestations
    """)

    db.commit()

    before = dump(db)

    db.execute("BEGIN IMMEDIATE")

    with pytest.raises(
        PermissionError,
        match="DURABLE_ADMINISTRATOR_ATTESTATION_REQUIRED",
    ):
        c["record"]()

    assert dump(db) == before

    db.rollback()


def test_non_hold_event_rejected(atomic_context):
    c = atomic_context
    db = c["connection"]

    db.execute("""
        UPDATE recovery_events
        SET status='VALIDATING'
    """)

    db.commit()

    before = dump(db)

    db.execute("BEGIN IMMEDIATE")

    with pytest.raises(RuntimeError):
        c["record"]()

    assert dump(db) == before

    db.rollback()


def test_lost_lock_rejected(atomic_context):
    c = atomic_context
    db = c["connection"]

    before = dump(db)

    c["lock"].assert_owned.side_effect = RuntimeError(
        "Process lock lost"
    )

    db.execute("BEGIN IMMEDIATE")

    with pytest.raises(RuntimeError):
        c["record"]()

    assert dump(db) == before

    db.rollback()


def test_evidence_write_failure_rolls_back(
    atomic_context,
    monkeypatch,
):
    c = atomic_context
    db = c["connection"]

    before = dump(db)

    repository_type = type(c["repository"])

    original = repository_type._record_in_transaction

    def fail_after_write(self, *, evidence):
        original(self, evidence=evidence)

        raise RuntimeError(
            "Injected failure after evidence write"
        )

    monkeypatch.setattr(
        repository_type,
        "_record_in_transaction",
        fail_after_write,
    )

    db.execute("BEGIN IMMEDIATE")

    with pytest.raises(
        RuntimeError,
        match="Injected failure",
    ):
        c["record"]()

    assert db.in_transaction

    assert dump(db) == before

    db.rollback()


def test_journal_write_failure_rolls_back(
    atomic_context,
    monkeypatch,
):
    c = atomic_context
    db = c["connection"]

    before = dump(db)

    journal_type = type(c["journal"])

    original = journal_type._insert_entry

    def fail_after_insert(self, entry):
        original(self, entry)

        if entry.status is JournalStatus.MANUAL_ATTESTED:
            raise RuntimeError(
                "Injected failure after journal write"
            )

    monkeypatch.setattr(
        journal_type,
        "_insert_entry",
        fail_after_insert,
    )

    db.execute("BEGIN IMMEDIATE")

    with pytest.raises(
        RuntimeError,
        match="Injected failure",
    ):
        c["record"]()

    assert db.in_transaction

    assert dump(db) == before

    db.rollback()
