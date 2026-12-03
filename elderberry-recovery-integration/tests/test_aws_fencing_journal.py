from copy import deepcopy
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionResult,
    FencingExecutionStatus,
)
from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    JournalExecutionOutcome,
)
from app.services.recovery_execution_journal import (
    build_journal_operation,
)
from app.services.aws_fencing_journal import (
    assess_aws_journal,
)


@pytest.fixture
def context():
    now = datetime.now(timezone.utc)

    request = FencingRequest(
        event_id="test-event",
        incident_id="test-incident",
        operation_id="test-operation",
        target_id="synthetic-nodegroup",
        requested_at=now-timedelta(seconds=5),
    )

    operation = build_journal_operation(
        request=request,
        attempt_id="test-attempt",
        lock_acquired_at=now-timedelta(seconds=10),
    )

    result = FencingExecutionResult(
        request=request,
        status=FencingExecutionStatus.REQUESTED,
        executor="aws:eks-fencing",
        completed_at=now-timedelta(seconds=1),
        reason="Synthetic accepted request",
    )

    update_id = str(uuid4())
    reference = "aws:eks:update:" + update_id

    record = {
        "operation_id": request.operation_id,
        "event_id": request.event_id,
        "incident_id": request.incident_id,
        "request": request.model_dump(mode="json"),
        "plan": {
            "operation_id": request.operation_id,
            "nodegroup_arn": request.target_id,
        },
        "state": "RECEIPT_RECORDED",
        "update_id": update_id,
        "receipt": {
            "result": result.model_dump(mode="json"),
            "update_id": update_id,
            "evidence_reference": reference,
            "reconcile_required": False,
        },
    }

    intent = JournalEntry(
        operation=operation,
        status=JournalStatus.INTENT_RECORDED,
        revision=0,
        recorded_at=now-timedelta(seconds=4),
        reason="Synthetic intent",
    )

    dispatch = JournalEntry(
        operation=operation,
        status=JournalStatus.DISPATCHING,
        revision=1,
        recorded_at=now-timedelta(seconds=3),
        reason="Synthetic dispatch",
    )

    recorded = JournalEntry(
        operation=operation,
        status=JournalStatus.RESULT_RECORDED,
        revision=2,
        recorded_at=now,
        outcome=JournalExecutionOutcome(
            result.status.value
        ),
        executor=result.executor,
        execution_completed_at=result.completed_at,
        execution_evidence_reference=reference,
        reason="Synthetic result",
    )

    return record, intent, dispatch, recorded


def assess(record, journal):
    decision = assess_aws_journal(
        record=record,
        journal=journal,
    )

    assert not decision.dispatch_authorized
    assert not decision.retry_authorized
    assert not decision.promotion_authorized
    assert not decision.lock_release_authorized

    return decision


def prepared(record):
    record = deepcopy(record)
    record["state"] = "PREPARED"
    record["update_id"] = None
    record["receipt"] = None
    return record


def test_prepared_intent(context):
    record, intent, _, _ = context

    result = assess(prepared(record), intent)

    assert result.reason == (
        "PREPARED_REQUIRES_LIVE_AUTHORIZATION"
    )
    assert not result.polling_candidate


def test_interrupted_dispatch(context):
    record, _, dispatch, _ = context

    result = assess(prepared(record), dispatch)

    assert result.reason == "DISPATCH_OUTCOME_UNKNOWN"
    assert not result.polling_candidate
    assert not result.journal_repair_candidate


def test_result_repair_candidate(context):
    record, _, dispatch, _ = context

    result = assess(record, dispatch)

    assert result.journal_repair_candidate
    assert not result.polling_candidate


def test_polling_candidate(context):
    record, _, _, journal = context

    result = assess(record, journal)

    assert result.polling_candidate
    assert not result.journal_repair_candidate


def test_missing_receipt(context):
    record, _, _, journal = context

    result = assess(prepared(record), journal)

    assert result.reason == "JOURNAL_STATE_MISMATCH"
    assert not result.polling_candidate


@pytest.mark.parametrize(
    "field",
    ["operation_id", "event_id", "incident_id"],
)
def test_identity_mismatch(context, field):
    record, _, _, journal = context

    record[field] = "different"

    result = assess(record, journal)

    assert result.reason == "RECORD_IDENTITY_MISMATCH"
    assert not result.polling_candidate


@pytest.mark.parametrize(
    "field",
    ["operation_id", "nodegroup_arn"],
)
def test_plan_mismatch(context, field):
    record, _, _, journal = context

    record["plan"][field] = "different"

    result = assess(record, journal)

    assert result.reason == "PLAN_IDENTITY_MISMATCH"
    assert not result.polling_candidate


def test_update_id_mismatch(context):
    record, _, _, journal = context

    record["update_id"] = str(uuid4())

    result = assess(record, journal)

    assert not result.polling_candidate
    assert not result.journal_repair_candidate


def test_reference_mismatch(context):
    record, _, _, journal = context

    record["receipt"]["evidence_reference"] = "invalid"

    assert not assess(
        record, journal
    ).polling_candidate


def test_reconcile_required(context):
    record, _, _, journal = context

    record["state"] = "RECONCILE_REQUIRED"

    result = assess(record, journal)

    assert result.reason == (
        "AWS_RECONCILIATION_REQUIRED"
    )
    assert not result.polling_candidate


def test_journal_reference_mismatch(context):
    record, _, _, journal = context

    journal = journal.model_copy(
        update={
            "execution_evidence_reference":
                "aws:eks:update:" + str(uuid4())
        }
    )

    result = assess(record, journal)

    assert result.reason == "JOURNAL_RESULT_MISMATCH"
    assert not result.polling_candidate


def test_invalid_journal(context):
    record, _, _, _ = context

    assert not assess(
        record, None
    ).polling_candidate


def test_invalid_record(context):
    _, _, _, journal = context

    assert not assess(
        {}, journal
    ).polling_candidate


def test_wrong_executor(context):
    record, _, _, journal = context

    record["receipt"]["result"]["executor"] = (
        "different-executor"
    )

    assert not assess(
        record, journal
    ).polling_candidate


def test_receipt_before_dispatch(context):
    record, _, dispatch, _ = context

    record["receipt"]["result"]["completed_at"] = (
        dispatch.recorded_at-timedelta(seconds=1)
    ).isoformat()

    result = assess(record, dispatch)

    assert result.reason == "RESULT_PREDATES_DISPATCH"
    assert not result.journal_repair_candidate


def test_receipt_with_intent(context):
    record, intent, _, _ = context

    result = assess(record, intent)

    assert not result.polling_candidate
    assert not result.journal_repair_candidate


def test_unknown_state(context):
    record, _, _, journal = context

    record["state"] = "UNKNOWN"

    assert not assess(
        record, journal
    ).polling_candidate
