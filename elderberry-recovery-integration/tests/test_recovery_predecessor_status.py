from datetime import datetime, timezone, timedelta

import pytest

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    JournalExecutionOutcome,
)

from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)

from app.services.recovery_predecessor_status import (
    is_manual_fencing_entry,
    validate_completed_predecessor,
    load_completed_predecessor,
)

from test_manual_fencing_journal import payload

from test_manual_fencing_journal_source_guard import (
    bound_context,
)

from test_manual_fencing_journal_repository import context


def make_entry(evidence):
    return JournalEntry(
        operation=evidence.operation,
        status=JournalStatus.MANUAL_ATTESTED,
        revision=1,
        recorded_at=datetime.now(timezone.utc),
        reason="Administrator-attested fencing",
    )


def test_manual_predecessor_valid(payload):
    evidence = ManualFencingJournalEvidence(**payload)
    entry = make_entry(evidence)

    assert is_manual_fencing_entry(entry)

    assert validate_completed_predecessor(
        entry=entry,
        manual_evidence=evidence,
    ) == entry


def test_manual_predecessor_requires_evidence(payload):
    evidence = ManualFencingJournalEvidence(**payload)

    with pytest.raises(PermissionError):
        validate_completed_predecessor(
            entry=make_entry(evidence),
        )


@pytest.mark.parametrize(
    "field",
    [
        "event_id",
        "incident_id",
        "attempt_id",
        "operation_id",
        "request_sha256",
    ],
)
def test_manual_predecessor_identity_mismatch(payload, field):
    evidence = ManualFencingJournalEvidence(**payload)
    entry = make_entry(evidence)

    value = (
        "b" * 64
        if field == "request_sha256"
        else "different-" + field
    )

    operation = entry.operation.model_copy(
        update={field: value}
    )

    changed = entry.model_copy(
        update={"operation": operation}
    )

    with pytest.raises(PermissionError):
        validate_completed_predecessor(
            entry=changed,
            manual_evidence=evidence,
        )


def test_incomplete_predecessor_rejected(payload):
    evidence = ManualFencingJournalEvidence(**payload)

    entry = JournalEntry(
        operation=evidence.operation,
        status=JournalStatus.INTENT_RECORDED,
        revision=0,
        recorded_at=datetime.now(timezone.utc),
        reason="Incomplete intent",
    )

    with pytest.raises(PermissionError):
        validate_completed_predecessor(entry=entry)


def test_verified_contract_preserved(payload):
    evidence = ManualFencingJournalEvidence(**payload)
    now = datetime.now(timezone.utc)

    entry = JournalEntry(
        operation=evidence.operation,
        status=JournalStatus.VERIFIED,
        revision=3,
        recorded_at=now,
        outcome=JournalExecutionOutcome.REQUESTED,
        executor="synthetic:executor",
        execution_completed_at=now,
        execution_evidence_reference="synthetic:execution",
        verifier="synthetic:verifier",
        verified_at=now,
        verification_evidence_reference="synthetic:verification",
        reason="Synthetic verified predecessor",
    )

    assert validate_completed_predecessor(
        entry=entry,
    ) == entry

    with pytest.raises(PermissionError):
        validate_completed_predecessor(
            entry=entry,
            manual_evidence=evidence,
        )


def test_durable_manual_predecessor(bound_context):
    connection, repository, evidence, lock = bound_context

    connection.execute("BEGIN IMMEDIATE")

    repository._record_in_transaction(
        evidence=evidence,
    )

    connection.commit()

    entry = make_entry(evidence)

    assert load_completed_predecessor(
        connection=connection,
        process_lock=lock,
        entry=entry,
    ) == entry

    assert not connection.in_transaction


def test_missing_durable_manual_predecessor(bound_context):
    connection, repository, evidence, lock = bound_context

    with pytest.raises(RuntimeError):
        load_completed_predecessor(
            connection=connection,
            process_lock=lock,
            entry=make_entry(evidence),
        )


def test_closed_incident_rejected(bound_context):
    connection, repository, evidence, lock = bound_context

    connection.execute("BEGIN IMMEDIATE")

    repository._record_in_transaction(
        evidence=evidence,
    )

    connection.commit()

    connection.execute(
        "UPDATE recovery_events SET incident_status='CLOSED'"
    )

    connection.commit()

    with pytest.raises(RuntimeError):
        load_completed_predecessor(
            connection=connection,
            process_lock=lock,
            entry=make_entry(evidence),
        )
