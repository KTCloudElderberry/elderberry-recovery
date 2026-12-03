from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from test_durable_stage_evidence_atomicity import (
    context,
)

from test_aws_fencing_journal_freshness import (
    journal_context,
)

from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionResult,
    FencingVerificationResult,
)

from app.services.aws_async_fencing_verifier import (
    assess_async_fencing_metadata,
)


@pytest.fixture
def metadata(journal_context):

    ctx = journal_context

    latest = ctx["journal_repository"].get_latest(
        ctx["operation_id"]
    )

    operation = latest.operation

    request = FencingRequest(
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        operation_id=operation.operation_id,
        target_id="synthetic-nodegroup",
        requested_at=operation.requested_at,
    )

    execution = FencingExecutionResult(
        request=request,
        status="REQUESTED",
        executor=latest.executor,
        completed_at=latest.execution_completed_at,
        reason="Synthetic execution receipt",
    )

    observation = FencingVerificationResult(
        request=request,
        status="VERIFIED",
        verifier="test:independent-fencing",
        checked_at=datetime.now(timezone.utc),
        reason="Synthetic independent observation",
        evidence_reference="test:independent-evidence",
        write_block_confirmed=True,
        persistent_fence_confirmed=True,
    )

    return {
        "request": request,
        "execution": execution,
        "observation": observation,
        "configured_target_id": request.target_id,
        "expected_verifier": observation.verifier,
        "execution_evidence_reference": (
            latest.execution_evidence_reference
        ),
        "journal_repository": (
            ctx["journal_repository"]
        ),
        "process_lock": ctx["lock"],
        "context_guard": lambda: True,
    }


def assert_no_authority(decision):

    for attribute in (
        "promotion_authorized",
        "retry_authorized",
        "lock_release_authorized",
        "persistent_fence_confirmed",
        "write_block_confirmed",
    ):
        assert getattr(decision, attribute) is False


def test_valid_async_metadata(
    metadata,
    journal_context,
):
    connection = journal_context["connection"]

    before = tuple(connection.iterdump())

    decision = assess_async_fencing_metadata(
        **metadata
    )

    assert decision.valid is True, decision.reason

    assert decision.reason == (
        "AWS_ASYNC_METADATA_VALID"
    )

    assert_no_authority(decision)

    assert tuple(connection.iterdump()) == before

    assert not connection.in_transaction


@pytest.mark.parametrize(
    "field,value",
    [
        ("request", None),
        ("execution", None),
        ("observation", None),
        ("configured_target_id", "wrong-target"),
        ("configured_target_id", ""),
        ("expected_verifier", "wrong-verifier"),
        ("expected_verifier", "internal:fallback"),
        ("expected_verifier", "aws:eks-fencing"),
        ("execution_evidence_reference", ""),
        ("execution_evidence_reference", "wrong-ref"),
    ],
)
def test_invalid_metadata(metadata, field, value):

    metadata[field] = value

    decision = assess_async_fencing_metadata(
        **metadata
    )

    assert decision.valid is False
    assert_no_authority(decision)


@pytest.mark.parametrize(
    "field,value",
    [
        ("executor", "wrong-executor"),
        ("completed_at", None),
        ("request", None),
    ],
)
def test_invalid_execution(metadata, field, value):

    metadata["execution"] = (
        metadata["execution"].model_copy(
            update={field: value}
        )
    )

    decision = assess_async_fencing_metadata(
        **metadata
    )

    assert decision.valid is False
    assert_no_authority(decision)


@pytest.mark.parametrize(
    "field,value",
    [
        ("write_block_confirmed", False),
        ("persistent_fence_confirmed", False),
        ("evidence_reference", None),
        ("verifier", "wrong-verifier"),
        ("request", None),
    ],
)
def test_invalid_observation(metadata, field, value):

    metadata["observation"] = (
        metadata["observation"].model_copy(
            update={field: value}
        )
    )

    decision = assess_async_fencing_metadata(
        **metadata
    )

    assert decision.valid is False
    assert_no_authority(decision)


def test_duplicate_evidence_reference(metadata):

    metadata["observation"] = (
        metadata["observation"].model_copy(
            update={
                "evidence_reference": (
                    metadata[
                        "execution_evidence_reference"
                    ]
                )
            }
        )
    )

    decision = assess_async_fencing_metadata(
        **metadata
    )

    assert decision.valid is False
    assert decision.reason == (
        "INVALID_EVIDENCE_REFERENCE"
    )

    assert_no_authority(decision)


def test_execution_timestamp_mismatch(metadata):

    execution = metadata["execution"]

    metadata["execution"] = execution.model_copy(
        update={
            "completed_at": (
                execution.completed_at
                + timedelta(microseconds=1)
            )
        }
    )

    decision = assess_async_fencing_metadata(
        **metadata
    )

    assert decision.valid is False
    assert decision.reason == (
        "JOURNAL_EXECUTION_MISMATCH"
    )

    assert_no_authority(decision)


def test_operation_identity_mismatch(metadata):

    request = metadata["request"].model_copy(
        update={"operation_id": str(uuid4())}
    )

    metadata["request"] = request

    for field in ("execution", "observation"):
        metadata[field] = metadata[field].model_copy(
            update={"request": request}
        )

    decision = assess_async_fencing_metadata(
        **metadata
    )

    assert decision.valid is False
    assert decision.reason == (
        "MISSING_FENCING_JOURNAL"
    )

    assert_no_authority(decision)


@pytest.mark.parametrize(
    "offset",
    [-31, 1],
)
def test_invalid_observation_timestamp(
    metadata,
    offset,
):
    metadata["observation"] = (
        metadata["observation"].model_copy(
            update={
                "checked_at": (
                    datetime.now(timezone.utc)
                    + timedelta(seconds=offset)
                )
            }
        )
    )

    decision = assess_async_fencing_metadata(
        **metadata
    )

    assert decision.valid is False
    assert_no_authority(decision)


@pytest.mark.parametrize(
    "elapsed,expected",
    [
        (60, True),
        (180, True),
        (280, True),
        (301, False),
    ],
)
def test_async_metadata_elapsed_time(
    metadata,
    monkeypatch,
    elapsed,
    expected,
):
    from app.services import (
        aws_fencing_journal_freshness,
        aws_fencing_freshness,
    )

    now = (
        metadata["request"].requested_at
        + timedelta(seconds=elapsed)
    )

    original = (
        aws_fencing_freshness
        .assess_aws_fencing_freshness
    )

    def controlled_assessment(**kwargs):
        return original(**kwargs, now=now)

    monkeypatch.setattr(
        aws_fencing_journal_freshness,
        "assess_aws_fencing_freshness",
        controlled_assessment,
    )

    metadata["observation"] = (
        metadata["observation"].model_copy(
            update={
                "checked_at": (
                    now - timedelta(seconds=1)
                )
            }
        )
    )

    decision = assess_async_fencing_metadata(
        **metadata
    )

    assert decision.valid is expected, decision.reason

    if expected:
        assert decision.reason == (
            "AWS_ASYNC_METADATA_VALID"
        )
    else:
        assert decision.reason == (
            "ASYNC_OPERATION_EXPIRED"
        )

    assert_no_authority(decision)


def test_context_guard_rejected(metadata):

    metadata["context_guard"] = lambda: False

    with pytest.raises(
        RuntimeError,
        match="Recovery context changed",
    ):
        assess_async_fencing_metadata(
            **metadata
        )


def test_foreign_keys_disabled(
    metadata,
    journal_context,
):
    connection = journal_context["connection"]

    connection.execute("PRAGMA foreign_keys=OFF")

    try:
        with pytest.raises(
            RuntimeError,
            match="Foreign keys required",
        ):
            assess_async_fencing_metadata(
                **metadata
            )
    finally:
        connection.execute(
            "PRAGMA foreign_keys=ON"
        )


def test_active_transaction_rejected(
    metadata,
    journal_context,
):
    connection = journal_context["connection"]

    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match="Unexpected transaction",
        ):
            assess_async_fencing_metadata(
                **metadata
            )
    finally:
        connection.rollback()
