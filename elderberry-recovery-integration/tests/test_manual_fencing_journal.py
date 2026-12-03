from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)

from app.models.recovery_execution_journal import (
    JournalOperation,
    RecoveryExecutionStage,
)


@pytest.fixture
def payload():
    now = datetime.now(timezone.utc)

    operation = JournalOperation(
        event_id="event-test",
        incident_id="incident-test",
        attempt_id="attempt-test",
        operation_id="operation-test",
        stage=RecoveryExecutionStage.PRIMARY_FENCING,
        predecessor_operation_ids=(),
        request_sha256="a" * 64,
        lock_acquired_at=now - timedelta(minutes=5),
        requested_at=now,
    )

    return {
        "operation": operation,
        "baseline_id": "baseline-test",
        "evidence_id": "evidence-test",
        "authority": "ADMINISTRATOR_ATTESTATION",
        "confirmed_at": now - timedelta(seconds=20),
        "observed_at": now - timedelta(seconds=1),
        "recorded_at": now,
        "write_block_confirmed": True,
        "replacement_prevention_confirmed": True,
        "alternative_compute_isolated": True,
        "continued_fencing_confirmed": True,
        "aws_checks_complete": True,
        "historical_wal_satisfied": True,
        "independently_verified": False,
    }


def test_valid_manual_fencing_journal(payload):
    evidence = ManualFencingJournalEvidence(**payload)

    assert evidence.authority == "ADMINISTRATOR_ATTESTATION"
    assert evidence.independently_verified is False
    assert evidence.execution_authorized is False
    assert evidence.promotion_authorized is False
    assert evidence.next_stage_authorized is False
    assert evidence.lock_release_allowed is False


@pytest.mark.parametrize(
    "field",
    [
        "write_block_confirmed",
        "replacement_prevention_confirmed",
        "alternative_compute_isolated",
        "continued_fencing_confirmed",
        "aws_checks_complete",
        "historical_wal_satisfied",
    ],
)
@pytest.mark.parametrize("value", [False, None, 1])
def test_incomplete_evidence_rejected(payload, field, value):
    payload[field] = value

    with pytest.raises(ValidationError):
        ManualFencingJournalEvidence(**payload)


def test_false_independent_claim_rejected(payload):
    payload["independently_verified"] = True

    with pytest.raises(ValidationError):
        ManualFencingJournalEvidence(**payload)


def test_wrong_authority_rejected(payload):
    payload["authority"] = "AWS_VERIFIED"

    with pytest.raises(ValidationError):
        ManualFencingJournalEvidence(**payload)


def test_stale_evidence_rejected(payload):
    payload["confirmed_at"] = (
        payload["recorded_at"] - timedelta(seconds=60)
    )
    payload["observed_at"] = (
        payload["recorded_at"] - timedelta(seconds=31)
    )

    with pytest.raises(ValidationError):
        ManualFencingJournalEvidence(**payload)


def test_future_observation_rejected(payload):
    payload["observed_at"] = (
        payload["recorded_at"] + timedelta(seconds=1)
    )

    with pytest.raises(ValidationError):
        ManualFencingJournalEvidence(**payload)


def test_observation_before_confirmation_rejected(payload):
    payload["observed_at"] = (
        payload["confirmed_at"] - timedelta(seconds=1)
    )

    with pytest.raises(ValidationError):
        ManualFencingJournalEvidence(**payload)


def test_confirmation_before_lock_rejected(payload):
    payload["confirmed_at"] = (
        payload["operation"].lock_acquired_at
        - timedelta(seconds=1)
    )

    with pytest.raises(ValidationError):
        ManualFencingJournalEvidence(**payload)


def test_wrong_stage_rejected(payload):
    operation = payload["operation"].model_dump()

    operation["stage"] = (
        RecoveryExecutionStage.CNPG_PROMOTION
    )

    operation["predecessor_operation_ids"] = (
        "previous-operation",
    )

    payload["operation"] = JournalOperation(**operation)

    with pytest.raises(ValidationError):
        ManualFencingJournalEvidence(**payload)


def test_evidence_is_immutable(payload):
    evidence = ManualFencingJournalEvidence(**payload)

    with pytest.raises(ValidationError):
        evidence.aws_checks_complete = False


def test_duplicate_evidence_identity_rejected(payload):
    payload["evidence_id"] = payload["baseline_id"]

    with pytest.raises(ValidationError):
        ManualFencingJournalEvidence(**payload)


def test_roundtrip(payload):
    evidence = ManualFencingJournalEvidence(**payload)

    restored = ManualFencingJournalEvidence.model_validate_json(
        evidence.model_dump_json()
    )

    assert restored == evidence
