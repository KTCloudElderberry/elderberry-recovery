"""Fail-closed Primary Fencing executor unit tests.

All requests and backends are synthetic.
No live infrastructure or database access is performed.
"""

from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.models.primary_fencing import (
    FencingExecutionResult,
    FencingExecutionStatus,
    FencingRequest,
)

from app.services.primary_fencing_executor import (
    PrimaryFencingExecutor,
    validate_fencing_execution_result,
)


TARGET = "synthetic:aws-primary"
EXECUTOR = "synthetic-executor"


class RecordingBackend:
    def __init__(self):
        self.calls = []

    def submit(self, request):
        self.calls.append(request)
        raise AssertionError(
            "Backend must not be invoked"
        )


@pytest.fixture
def backend():
    return RecordingBackend()


@pytest.fixture
def fencing_request():
    return FencingRequest(
        event_id="synthetic-event-001",
        incident_id="synthetic-incident-001",
        operation_id="synthetic-operation-001",
        target_id=TARGET,
        requested_at=(
            datetime.now(timezone.utc)
            - timedelta(seconds=3)
        ),
    )


@pytest.fixture
def execution_result(fencing_request):
    return FencingExecutionResult(
        request=fencing_request,
        status=FencingExecutionStatus.REQUESTED,
        executor=EXECUTOR,
        completed_at=(
            fencing_request.requested_at
            + timedelta(seconds=1)
        ),
        reason="Synthetic request accepted",
    )


def validate_result(request, result, executor=EXECUTOR):
    return validate_fencing_execution_result(
        request=request,
        result=result,
        expected_executor=executor,
    )


def test_missing_target_blocks_execution(
    fencing_request,
    backend,
):
    executor = PrimaryFencingExecutor(
        backend=backend,
    )

    result = executor.execute(fencing_request)

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "target is not configured" in result.reason
    assert backend.calls == []


def test_target_mismatch_blocks_execution(
    fencing_request,
    backend,
):
    executor = PrimaryFencingExecutor(
        configured_target_id="synthetic:other-primary",
        backend=backend,
    )

    result = executor.execute(fencing_request)

    assert result.status == FencingExecutionStatus.FAILED
    assert "target does not match" in result.reason
    assert backend.calls == []


def test_missing_backend_blocks_execution(
    fencing_request,
):
    executor = PrimaryFencingExecutor(
        configured_target_id=TARGET,
    )

    result = executor.execute(fencing_request)

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "backend is unavailable" in result.reason


def test_backend_does_not_grant_execution_authority(
    fencing_request,
    backend,
):
    executor = PrimaryFencingExecutor(
        configured_target_id=TARGET,
        backend=backend,
    )

    result = executor.execute(fencing_request)

    assert result.status == FencingExecutionStatus.FAILED
    assert "authorization" in result.reason
    assert backend.calls == []


def test_repeated_requests_never_invoke_backend(
    fencing_request,
    backend,
):
    executor = PrimaryFencingExecutor(
        configured_target_id=TARGET,
        backend=backend,
    )

    results = [
        executor.execute(fencing_request)
        for _ in range(10)
    ]

    assert all(
        result.status == FencingExecutionStatus.FAILED
        for result in results
    )

    assert backend.calls == []


@pytest.mark.parametrize(
    "target",
    ["", "   ", " padded ", 123, "x" * 513],
)
def test_invalid_configured_target(target):
    with pytest.raises(ValueError):
        PrimaryFencingExecutor(
            configured_target_id=target,
        )


@pytest.mark.parametrize(
    "request_value",
    [None, {}, [], "invalid", 123],
)
def test_invalid_request_type(
    request_value,
    backend,
):
    executor = PrimaryFencingExecutor(
        configured_target_id=TARGET,
        backend=backend,
    )

    with pytest.raises(ValueError):
        executor.execute(request_value)

    assert backend.calls == []


def test_stale_request_blocks_execution(
    fencing_request,
    backend,
):
    request = fencing_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    executor = PrimaryFencingExecutor(
        configured_target_id=TARGET,
        backend=backend,
    )

    result = executor.execute(request)

    assert result.status == FencingExecutionStatus.FAILED
    assert "stale" in result.reason
    assert backend.calls == []


def test_future_request_is_rejected(
    fencing_request,
    backend,
):
    request = fencing_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    executor = PrimaryFencingExecutor(
        configured_target_id=TARGET,
        backend=backend,
    )

    with pytest.raises(ValueError, match="future"):
        executor.execute(request)

    assert backend.calls == []


@pytest.mark.parametrize(
    "field",
    ["event_id", "incident_id", "operation_id", "target_id"],
)
def test_modified_invalid_request_is_revalidated(
    fencing_request,
    backend,
    field,
):
    request = fencing_request.model_copy(
        update={field: ""}
    )

    executor = PrimaryFencingExecutor(
        configured_target_id=TARGET,
        backend=backend,
    )

    with pytest.raises(ValidationError):
        executor.execute(request)

    assert backend.calls == []


def test_blocked_result_preserves_request_identity(
    fencing_request,
    backend,
):
    executor = PrimaryFencingExecutor(
        configured_target_id=TARGET,
        backend=backend,
    )

    result = executor.execute(fencing_request)

    assert result.request == fencing_request
    assert result.completed_at >= fencing_request.requested_at
    assert result.completed_at.tzinfo is not None
    assert backend.calls == []


@pytest.mark.parametrize(
    "status",
    ["REQUESTED", "FAILED", "UNKNOWN"],
)
def test_valid_execution_result_metadata(
    fencing_request,
    execution_result,
    status,
):
    candidate = execution_result.model_copy(
        update={
            "status": FencingExecutionStatus(status)
        }
    )

    result = validate_result(
        fencing_request,
        candidate,
    )

    assert result == candidate
    assert result.status == FencingExecutionStatus(status)


@pytest.mark.parametrize(
    "candidate",
    [None, {}, [], "invalid", 123],
)
def test_invalid_execution_result_returns_unknown(
    fencing_request,
    candidate,
):
    result = validate_result(
        fencing_request,
        candidate,
    )

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "Invalid fencing execution result" in result.reason


@pytest.mark.parametrize(
    "field",
    ["event_id", "incident_id", "operation_id", "target_id"],
)
def test_execution_request_identity_mismatch(
    fencing_request,
    execution_result,
    field,
):
    other_request = fencing_request.model_copy(
        update={field: "synthetic:other-identity"}
    )

    candidate = execution_result.model_copy(
        update={"request": other_request}
    )

    result = validate_result(
        fencing_request,
        candidate,
    )

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "request mismatch" in result.reason


def test_execution_timestamp_identity_mismatch(
    fencing_request,
    execution_result,
):
    other_request = fencing_request.model_copy(
        update={
            "requested_at": (
                fencing_request.requested_at
                - timedelta(seconds=1)
            )
        }
    )

    candidate = execution_result.model_copy(
        update={"request": other_request}
    )

    result = validate_result(
        fencing_request,
        candidate,
    )

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "request mismatch" in result.reason


def test_executor_identity_mismatch(
    fencing_request,
    execution_result,
):
    candidate = execution_result.model_copy(
        update={"executor": "synthetic-other-executor"}
    )

    result = validate_result(
        fencing_request,
        candidate,
    )

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "executor identity mismatch" in result.reason


@pytest.mark.parametrize(
    "executor",
    [None, "", "   ", " padded ", 123, "x" * 129],
)
def test_invalid_expected_executor(
    fencing_request,
    execution_result,
    executor,
):
    with pytest.raises(ValueError):
        validate_result(
            fencing_request,
            execution_result,
            executor,
        )


def test_future_execution_result_returns_unknown(
    fencing_request,
    execution_result,
):
    candidate = execution_result.model_copy(
        update={
            "completed_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    result = validate_result(
        fencing_request,
        candidate,
    )

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "future" in result.reason


def test_stale_execution_result_returns_unknown(
    fencing_request,
    execution_result,
):
    request = fencing_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=90)
            )
        }
    )

    candidate = execution_result.model_copy(
        update={
            "request": request,
            "completed_at": (
                request.requested_at
                + timedelta(seconds=1)
            ),
        }
    )

    result = validate_result(request, candidate)

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "execution result is stale" in result.reason


def test_stale_request_with_recent_result_is_blocked(
    fencing_request,
    execution_result,
):
    request = fencing_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=90)
            )
        }
    )

    candidate = execution_result.model_copy(
        update={
            "request": request,
            "completed_at": datetime.now(timezone.utc),
        }
    )

    result = validate_result(request, candidate)

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "execution request is stale" in result.reason


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "VERIFIED"),
        ("executor", ""),
        ("reason", ""),
        ("completed_at", None),
    ],
)
def test_modified_invalid_result_returns_unknown(
    fencing_request,
    execution_result,
    field,
    value,
):
    candidate = execution_result.model_copy(
        update={field: value}
    )

    result = validate_result(
        fencing_request,
        candidate,
    )

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "validation failed" in result.reason


def test_execution_result_predating_request_is_blocked(
    fencing_request,
    execution_result,
):
    candidate = execution_result.model_copy(
        update={
            "completed_at": (
                fencing_request.requested_at
                - timedelta(seconds=1)
            )
        }
    )

    result = validate_result(
        fencing_request,
        candidate,
    )

    assert result.status == FencingExecutionStatus.UNKNOWN


def test_result_validation_exception_returns_unknown(
    fencing_request,
    execution_result,
    monkeypatch,
):
    def fail_validation(cls, value, *args, **kwargs):
        raise RuntimeError("Synthetic validation failure")

    monkeypatch.setattr(
        FencingExecutionResult,
        "model_validate",
        classmethod(fail_validation),
    )

    result = validate_result(
        fencing_request,
        execution_result,
    )

    assert result.status == FencingExecutionStatus.UNKNOWN
    assert "validation failed" in result.reason


def test_requested_result_is_not_promotion_authority(
    fencing_request,
    execution_result,
):
    result = validate_result(
        fencing_request,
        execution_result,
    )

    assert result.status == FencingExecutionStatus.REQUESTED
    assert not hasattr(result, "promotion_authorized")
    assert not hasattr(result, "execution_authorized")
    assert "VERIFIED" not in {
        status.value
        for status in FencingExecutionStatus
    }
