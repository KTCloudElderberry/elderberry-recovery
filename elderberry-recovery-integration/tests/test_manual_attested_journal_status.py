from datetime import datetime, timezone, timedelta

import pytest

from app.models.recovery_execution_journal import (
    JournalOperation,
    JournalEntry,
    JournalStatus,
    JournalExecutionOutcome,
    RecoveryExecutionStage,
    validate_journal_transition,
)


@pytest.fixture
def intent():
    now = datetime.now(timezone.utc)

    operation = JournalOperation(
        event_id="event-test",
        incident_id="incident-test",
        attempt_id="attempt-test",
        operation_id="fencing-test",
        stage=RecoveryExecutionStage.PRIMARY_FENCING,
        predecessor_operation_ids=(),
        request_sha256="a" * 64,
        lock_acquired_at=now - timedelta(minutes=1),
        requested_at=now,
    )

    return JournalEntry(
        operation=operation,
        status=JournalStatus.INTENT_RECORDED,
        revision=0,
        recorded_at=now,
        reason="Manual evidence recording intent",
    )


def attested(intent, **updates):
    values = {
        "operation": intent.operation,
        "status": JournalStatus.MANUAL_ATTESTED,
        "revision": 1,
        "recorded_at": datetime.now(timezone.utc),
        "reason": "Administrator-attested fencing",
    }

    values.update(updates)

    return JournalEntry(**values)


def test_manual_attestation_transition(intent):
    entry = attested(intent)

    assert validate_journal_transition(
        intent, entry
    ) == entry

    assert entry.status is JournalStatus.MANUAL_ATTESTED
    assert entry.status is not JournalStatus.VERIFIED


def test_manual_attestation_grants_no_authority(intent):
    entry = attested(intent)

    assert entry.execution_authorized is False
    assert entry.next_stage_authorized is False
    assert entry.finalization_authorized is False
    assert entry.lock_release_allowed is False
    assert entry.retry_allowed is False
    assert entry.rollback_allowed is False


@pytest.mark.parametrize("revision", [0, 2, 3, 4])
def test_invalid_manual_revision(intent, revision):
    with pytest.raises(ValueError):
        attested(intent, revision=revision)


def test_manual_attestation_requires_fencing_stage(intent):
    operation = JournalOperation.model_validate({
        **intent.operation.model_dump(),
        "stage": RecoveryExecutionStage.CNPG_PROMOTION,
        "predecessor_operation_ids": ("previous-test",),
    })

    with pytest.raises(ValueError):
        attested(intent, operation=operation)


def test_manual_attestation_rejects_execution_claim(intent):
    with pytest.raises(ValueError):
        attested(
            intent,
            outcome=JournalExecutionOutcome.REQUESTED,
            executor="aws:test",
            execution_completed_at=intent.recorded_at,
            execution_evidence_reference="aws:test-receipt",
        )


def test_manual_attestation_rejects_verification_claim(intent):
    with pytest.raises(ValueError):
        attested(
            intent,
            verifier="independent:test",
            verified_at=intent.recorded_at,
            verification_evidence_reference="test-observation",
        )


def test_manual_attestation_is_terminal(intent):
    entry = attested(intent)

    following = JournalEntry(
        operation=entry.operation,
        status=JournalStatus.HOLD,
        revision=2,
        recorded_at=datetime.now(timezone.utc),
        reason="Invalid subsequent transition",
    )

    with pytest.raises(ValueError):
        validate_journal_transition(entry, following)


def test_manual_attestation_roundtrip(intent):
    entry = attested(intent)

    assert JournalEntry.model_validate_json(
        entry.model_dump_json()
    ) == entry
