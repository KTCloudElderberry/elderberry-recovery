"""Primary Fencing verifier metadata tests.

All requests, execution results and observations are synthetic.
No infrastructure clients or database connections are used.
"""

from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.models.primary_fencing import (
    FencingExecutionResult,
    FencingExecutionStatus,
    FencingRequest,
    FencingVerificationResult,
    FencingVerificationStatus,
)

from app.services.primary_fencing_verifier import (
    PrimaryFencingVerifier,
    MAX_VERIFICATION_AGE,
)


TARGET = "synthetic:aws-primary"
EXECUTOR = "synthetic-executor"
VERIFIER = "synthetic-independent-verifier"


@pytest.fixture
def fencing_request():
    return FencingRequest(
        event_id="synthetic-event-001",
        incident_id="synthetic-incident-001",
        operation_id="synthetic-operation-001",
        target_id=TARGET,
        requested_at=(
            datetime.now(timezone.utc)
            - timedelta(seconds=6)
        ),
    )


@pytest.fixture
def execution(fencing_request):
    return FencingExecutionResult(
        request=fencing_request,
        status=FencingExecutionStatus.REQUESTED,
        executor=EXECUTOR,
        completed_at=(
            fencing_request.requested_at
            + timedelta(seconds=2)
        ),
        reason="Synthetic fencing request accepted",
    )


@pytest.fixture
def observation(fencing_request):
    return FencingVerificationResult(
        request=fencing_request,
        status=FencingVerificationStatus.VERIFIED,
        verifier=VERIFIER,
        checked_at=(
            fencing_request.requested_at
            + timedelta(seconds=4)
        ),
        reason="Synthetic fencing evidence",
        evidence_reference="synthetic:evidence-001",
        write_block_confirmed=True,
        persistent_fence_confirmed=True,
    )


@pytest.fixture
def verifier():
    return PrimaryFencingVerifier(
        configured_target_id=TARGET,
        expected_executor=EXECUTOR,
        expected_verifier=VERIFIER,
    )


def verify(verifier, request, execution, observation):
    return verifier.verify(
        request=request,
        execution=execution,
        observation=observation,
    )


def assert_unknown(result, request, reason=None):
    assert result.status == FencingVerificationStatus.UNKNOWN
    assert result.request == request
    assert result.write_block_confirmed is False
    assert result.persistent_fence_confirmed is False
    assert result.evidence_reference is None
    assert result.checked_at >= request.requested_at
    assert result.checked_at.tzinfo is not None

    if reason is not None:
        assert reason in result.reason


def test_valid_independent_metadata(
    verifier,
    fencing_request,
    execution,
    observation,
):
    result = verify(
        verifier,
        fencing_request,
        execution,
        observation,
    )

    assert result == observation
    assert result.status == FencingVerificationStatus.VERIFIED


def test_verification_age_policy():
    assert MAX_VERIFICATION_AGE == timedelta(seconds=30)


@pytest.mark.parametrize(
    "field,value",
    [
        ("configured_target_id", None),
        ("configured_target_id", ""),
        ("configured_target_id", "   "),
        ("configured_target_id", " padded "),
        ("configured_target_id", 123),
        ("configured_target_id", "x" * 513),
        ("expected_executor", None),
        ("expected_executor", ""),
        ("expected_executor", "   "),
        ("expected_executor", " padded "),
        ("expected_executor", 123),
        ("expected_executor", "x" * 129),
        ("expected_verifier", None),
        ("expected_verifier", ""),
        ("expected_verifier", "   "),
        ("expected_verifier", " padded "),
        ("expected_verifier", 123),
        ("expected_verifier", "x" * 129),
    ],
)
def test_invalid_configuration(field, value):
    config = {
        "configured_target_id": TARGET,
        "expected_executor": EXECUTOR,
        "expected_verifier": VERIFIER,
    }

    config[field] = value

    with pytest.raises(ValueError):
        PrimaryFencingVerifier(**config)


def test_executor_and_verifier_must_differ():
    with pytest.raises(ValueError, match="must differ"):
        PrimaryFencingVerifier(
            configured_target_id=TARGET,
            expected_executor=EXECUTOR,
            expected_verifier=EXECUTOR,
        )


@pytest.mark.parametrize(
    "invalid_request",
    [None, {}, [], "invalid", 123],
)
def test_invalid_request_type(
    verifier,
    invalid_request,
    execution,
    observation,
):
    with pytest.raises(ValueError):
        verify(
            verifier,
            invalid_request,
            execution,
            observation,
        )


@pytest.mark.parametrize(
    "field",
    ["event_id", "incident_id", "operation_id", "target_id"],
)
def test_modified_invalid_request(
    verifier,
    fencing_request,
    execution,
    observation,
    field,
):
    request = fencing_request.model_copy(
        update={field: ""}
    )

    with pytest.raises(ValidationError):
        verify(
            verifier,
            request,
            execution,
            observation,
        )


def test_future_request_is_rejected(
    verifier,
    fencing_request,
    execution,
    observation,
):
    request = fencing_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    with pytest.raises(ValueError, match="future"):
        verify(
            verifier,
            request,
            execution,
            observation,
        )


def test_target_mismatch(
    verifier,
    fencing_request,
    execution,
    observation,
):
    request = fencing_request.model_copy(
        update={"target_id": "synthetic:other-primary"}
    )

    result = verify(
        verifier,
        request,
        execution,
        observation,
    )

    assert_unknown(
        result,
        request,
        "target does not match",
    )


def test_stale_request(
    verifier,
    fencing_request,
    execution,
    observation,
):
    request = fencing_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=90)
            )
        }
    )

    result = verify(
        verifier,
        request,
        execution,
        observation,
    )

    assert_unknown(result, request, "request is stale")


@pytest.mark.parametrize(
    "invalid_execution",
    [None, {}, [], "invalid", 123],
)
def test_missing_or_invalid_execution(
    verifier,
    fencing_request,
    observation,
    invalid_execution,
):
    result = verify(
        verifier,
        fencing_request,
        invalid_execution,
        observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "execution result is unavailable",
    )


@pytest.mark.parametrize(
    "field",
    ["event_id", "incident_id", "operation_id", "target_id"],
)
def test_execution_request_identity_mismatch(
    verifier,
    fencing_request,
    execution,
    observation,
    field,
):
    other_request = fencing_request.model_copy(
        update={field: "synthetic:other-identity"}
    )

    candidate = execution.model_copy(
        update={"request": other_request}
    )

    result = verify(
        verifier,
        fencing_request,
        candidate,
        observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "execution request mismatch",
    )


def test_execution_request_timestamp_mismatch(
    verifier,
    fencing_request,
    execution,
    observation,
):
    other_request = fencing_request.model_copy(
        update={
            "requested_at": (
                fencing_request.requested_at
                - timedelta(seconds=1)
            )
        }
    )

    candidate = execution.model_copy(
        update={"request": other_request}
    )

    result = verify(
        verifier,
        fencing_request,
        candidate,
        observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "execution request mismatch",
    )


def test_executor_identity_mismatch(
    verifier,
    fencing_request,
    execution,
    observation,
):
    candidate = execution.model_copy(
        update={"executor": "synthetic:other-executor"}
    )

    result = verify(
        verifier,
        fencing_request,
        candidate,
        observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "executor identity mismatch",
    )


@pytest.mark.parametrize(
    "status",
    [
        FencingExecutionStatus.FAILED,
        FencingExecutionStatus.UNKNOWN,
    ],
)
def test_unconfirmed_execution(
    verifier,
    fencing_request,
    execution,
    observation,
    status,
):
    candidate = execution.model_copy(
        update={"status": status}
    )

    result = verify(
        verifier,
        fencing_request,
        candidate,
        observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "execution is not confirmed",
    )


def test_future_execution_timestamp(
    verifier,
    fencing_request,
    execution,
    observation,
):
    candidate = execution.model_copy(
        update={
            "completed_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    result = verify(
        verifier,
        fencing_request,
        candidate,
        observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "execution timestamp is in the future",
    )


@pytest.mark.parametrize(
    "invalid_observation",
    [None, {}, [], "invalid", 123],
)
def test_missing_or_invalid_observation(
    verifier,
    fencing_request,
    execution,
    invalid_observation,
):
    result = verify(
        verifier,
        fencing_request,
        execution,
        invalid_observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "Independent fencing evidence is unavailable",
    )


@pytest.mark.parametrize(
    "field",
    ["event_id", "incident_id", "operation_id", "target_id"],
)
def test_observation_request_identity_mismatch(
    verifier,
    fencing_request,
    execution,
    observation,
    field,
):
    other_request = fencing_request.model_copy(
        update={field: "synthetic:other-identity"}
    )

    candidate = observation.model_copy(
        update={"request": other_request}
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert_unknown(
        result,
        fencing_request,
        "observation request mismatch",
    )


def test_observation_request_timestamp_mismatch(
    verifier,
    fencing_request,
    execution,
    observation,
):
    other_request = fencing_request.model_copy(
        update={
            "requested_at": (
                fencing_request.requested_at
                - timedelta(seconds=1)
            )
        }
    )

    candidate = observation.model_copy(
        update={"request": other_request}
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert_unknown(
        result,
        fencing_request,
        "observation request mismatch",
    )


@pytest.mark.parametrize(
    "identity",
    [EXECUTOR, "synthetic:other-verifier"],
)
def test_verifier_identity_mismatch(
    verifier,
    fencing_request,
    execution,
    observation,
    identity,
):
    candidate = observation.model_copy(
        update={"verifier": identity}
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert_unknown(
        result,
        fencing_request,
        "verifier identity mismatch",
    )


def test_future_observation_timestamp(
    verifier,
    fencing_request,
    execution,
    observation,
):
    candidate = observation.model_copy(
        update={
            "checked_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert_unknown(
        result,
        fencing_request,
        "observation timestamp is in the future",
    )


def test_observation_predates_execution(
    verifier,
    fencing_request,
    execution,
    observation,
):
    candidate = observation.model_copy(
        update={
            "checked_at": (
                fencing_request.requested_at
                + timedelta(seconds=1)
            )
        }
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert_unknown(
        result,
        fencing_request,
        "observation predates execution result",
    )


def test_observation_at_execution_timestamp(
    verifier,
    fencing_request,
    execution,
    observation,
):
    candidate = observation.model_copy(
        update={"checked_at": execution.completed_at}
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert result == candidate


def test_not_fenced_observation_is_preserved(
    verifier,
    fencing_request,
    execution,
    observation,
):
    candidate = observation.model_copy(
        update={
            "status": FencingVerificationStatus.NOT_FENCED,
            "write_block_confirmed": False,
            "persistent_fence_confirmed": False,
            "reason": "Synthetic primary remains writable",
        }
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert result == candidate
    assert result.status == FencingVerificationStatus.NOT_FENCED


def test_unknown_observation_remains_blocked(
    verifier,
    fencing_request,
    execution,
    observation,
):
    candidate = observation.model_copy(
        update={
            "status": FencingVerificationStatus.UNKNOWN,
            "write_block_confirmed": False,
            "persistent_fence_confirmed": False,
            "evidence_reference": None,
        }
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert_unknown(
        result,
        fencing_request,
        "could not be verified",
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("write_block_confirmed", False),
        ("persistent_fence_confirmed", False),
        ("evidence_reference", None),
        ("evidence_reference", ""),
        ("evidence_reference", "   "),
        ("status", "REQUESTED"),
        ("verifier", ""),
        ("reason", ""),
        ("checked_at", None),
    ],
)
def test_invalid_verified_observation(
    verifier,
    fencing_request,
    execution,
    observation,
    field,
    value,
):
    candidate = observation.model_copy(
        update={field: value}
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert_unknown(
        result,
        fencing_request,
        "evidence validation failed",
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "VERIFIED"),
        ("executor", ""),
        ("reason", ""),
        ("completed_at", None),
    ],
)
def test_invalid_execution_metadata(
    verifier,
    fencing_request,
    execution,
    observation,
    field,
    value,
):
    candidate = execution.model_copy(
        update={field: value}
    )

    result = verify(
        verifier,
        fencing_request,
        candidate,
        observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "evidence validation failed",
    )


def test_observation_predates_request(
    verifier,
    fencing_request,
    execution,
    observation,
):
    candidate = observation.model_copy(
        update={
            "checked_at": (
                fencing_request.requested_at
                - timedelta(seconds=1)
            )
        }
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert_unknown(
        result,
        fencing_request,
        "evidence validation failed",
    )


def test_execution_validation_exception(
    verifier,
    fencing_request,
    execution,
    observation,
    monkeypatch,
):
    def fail_validation(cls, value, *args, **kwargs):
        raise RuntimeError("Synthetic execution validation error")

    monkeypatch.setattr(
        FencingExecutionResult,
        "model_validate",
        classmethod(fail_validation),
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "evidence validation failed",
    )


def test_observation_validation_exception(
    verifier,
    fencing_request,
    execution,
    observation,
    monkeypatch,
):
    def fail_validation(cls, value, *args, **kwargs):
        raise RuntimeError("Synthetic observation validation error")

    monkeypatch.setattr(
        FencingVerificationResult,
        "model_validate",
        classmethod(fail_validation),
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        observation,
    )

    assert_unknown(
        result,
        fencing_request,
        "evidence validation failed",
    )


def test_request_acceptance_alone_is_not_fencing(
    verifier,
    fencing_request,
    execution,
):
    assert execution.status == FencingExecutionStatus.REQUESTED

    result = verify(
        verifier,
        fencing_request,
        execution,
        None,
    )

    assert_unknown(result, fencing_request)


def test_unreachability_is_not_fencing_evidence(
    verifier,
    fencing_request,
    execution,
    observation,
):
    candidate = observation.model_copy(
        update={
            "status": FencingVerificationStatus.UNKNOWN,
            "reason": "Synthetic primary is unreachable",
            "write_block_confirmed": False,
            "persistent_fence_confirmed": False,
            "evidence_reference": None,
        }
    )

    result = verify(
        verifier,
        fencing_request,
        execution,
        candidate,
    )

    assert_unknown(result, fencing_request)


def test_verified_metadata_grants_no_promotion_authority(
    verifier,
    fencing_request,
    execution,
    observation,
):
    result = verify(
        verifier,
        fencing_request,
        execution,
        observation,
    )

    assert result.status == FencingVerificationStatus.VERIFIED

    for attribute in (
        "promotion_authorized",
        "execution_authorized",
        "recovery_authorized",
    ):
        assert not hasattr(result, attribute)
