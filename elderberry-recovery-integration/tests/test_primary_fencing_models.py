"""Unit tests for internal Primary Fencing models.

All identifiers and evidence are synthetic.
No infrastructure clients or databases are used.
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


@pytest.fixture
def request_data():
    return {
        "event_id": "synthetic-event-001",
        "incident_id": "synthetic-incident-001",
        "operation_id": "synthetic-operation-001",
        "target_id": "synthetic:aws-primary",
        "requested_at": datetime.now(timezone.utc),
    }


@pytest.fixture
def fencing_request(request_data):
    return FencingRequest(**request_data)


@pytest.fixture
def execution_data(fencing_request):
    return {
        "request": fencing_request,
        "status": FencingExecutionStatus.REQUESTED,
        "executor": "synthetic-executor",
        "completed_at": (
            fencing_request.requested_at
            + timedelta(seconds=1)
        ),
        "reason": "Synthetic request accepted",
    }


@pytest.fixture
def verification_data(fencing_request):
    return {
        "request": fencing_request,
        "status": FencingVerificationStatus.VERIFIED,
        "verifier": "synthetic-verifier",
        "checked_at": (
            fencing_request.requested_at
            + timedelta(seconds=2)
        ),
        "reason": "Synthetic fencing evidence",
        "evidence_reference": "synthetic-evidence-001",
        "write_block_confirmed": True,
        "persistent_fence_confirmed": True,
    }


def test_valid_fencing_request(request_data):
    result = FencingRequest(**request_data)

    assert result.event_id == request_data["event_id"]
    assert result.incident_id == request_data["incident_id"]
    assert result.operation_id == request_data["operation_id"]
    assert result.target_id == request_data["target_id"]
    assert result.requested_at == request_data["requested_at"]


@pytest.mark.parametrize(
    "field",
    [
        "event_id",
        "incident_id",
        "operation_id",
        "target_id",
    ],
)
@pytest.mark.parametrize(
    "value",
    ["", "   ", None, 123],
)
def test_invalid_request_identifier(
    request_data,
    field,
    value,
):
    request_data[field] = value

    with pytest.raises(ValidationError):
        FencingRequest(**request_data)


@pytest.mark.parametrize(
    "field",
    ["event_id", "incident_id", "operation_id"],
)
def test_request_identifier_length_limit(
    request_data,
    field,
):
    request_data[field] = "x" * 129

    with pytest.raises(ValidationError):
        FencingRequest(**request_data)


def test_target_identifier_length_limit(request_data):
    request_data["target_id"] = "x" * 513

    with pytest.raises(ValidationError):
        FencingRequest(**request_data)


@pytest.mark.parametrize(
    "field",
    [
        "event_id",
        "incident_id",
        "operation_id",
        "target_id",
        "requested_at",
    ],
)
def test_missing_request_field(request_data, field):
    del request_data[field]

    with pytest.raises(ValidationError):
        FencingRequest(**request_data)


def test_request_requires_timezone(request_data):
    request_data["requested_at"] = (
        request_data["requested_at"].replace(tzinfo=None)
    )

    with pytest.raises(ValidationError):
        FencingRequest(**request_data)


def test_request_rejects_extra_fields(request_data):
    request_data["authorized"] = True

    with pytest.raises(ValidationError):
        FencingRequest(**request_data)


def test_request_is_frozen(fencing_request):
    with pytest.raises(ValidationError):
        fencing_request.target_id = "another-target"


@pytest.mark.parametrize(
    "status",
    ["REQUESTED", "FAILED", "UNKNOWN"],
)
def test_execution_statuses(execution_data, status):
    execution_data["status"] = status

    result = FencingExecutionResult(**execution_data)

    assert result.status == FencingExecutionStatus(status)
    assert result.request == execution_data["request"]


@pytest.mark.parametrize(
    "status",
    ["VERIFIED", "COMPLETED", "SUCCESS", "INVALID"],
)
def test_invalid_execution_status(execution_data, status):
    execution_data["status"] = status

    with pytest.raises(ValidationError):
        FencingExecutionResult(**execution_data)


def test_execution_cannot_predate_request(execution_data):
    execution_data["completed_at"] = (
        execution_data["request"].requested_at
        - timedelta(seconds=1)
    )

    with pytest.raises(ValidationError):
        FencingExecutionResult(**execution_data)


def test_execution_requires_timezone(execution_data):
    execution_data["completed_at"] = (
        execution_data["completed_at"].replace(tzinfo=None)
    )

    with pytest.raises(ValidationError):
        FencingExecutionResult(**execution_data)


@pytest.mark.parametrize(
    "field",
    ["executor", "reason"],
)
@pytest.mark.parametrize(
    "value",
    ["", "   ", None, 123],
)
def test_invalid_execution_metadata(
    execution_data,
    field,
    value,
):
    execution_data[field] = value

    with pytest.raises(ValidationError):
        FencingExecutionResult(**execution_data)


def test_execution_rejects_extra_fields(execution_data):
    execution_data["promotion_authorized"] = True

    with pytest.raises(ValidationError):
        FencingExecutionResult(**execution_data)


def test_execution_result_is_frozen(execution_data):
    result = FencingExecutionResult(**execution_data)

    with pytest.raises(ValidationError):
        result.status = FencingExecutionStatus.UNKNOWN


def test_valid_verified_result(verification_data):
    result = FencingVerificationResult(**verification_data)

    assert result.status == FencingVerificationStatus.VERIFIED
    assert result.write_block_confirmed is True
    assert result.persistent_fence_confirmed is True
    assert result.evidence_reference


@pytest.mark.parametrize(
    "status",
    ["NOT_FENCED", "UNKNOWN"],
)
def test_unverified_results(verification_data, status):
    verification_data.update(
        status=status,
        write_block_confirmed=False,
        persistent_fence_confirmed=False,
        evidence_reference=None,
    )

    result = FencingVerificationResult(**verification_data)

    assert result.status == FencingVerificationStatus(status)
    assert result.write_block_confirmed is False
    assert result.persistent_fence_confirmed is False


@pytest.mark.parametrize(
    "status",
    ["REQUESTED", "FAILED", "COMPLETED", "INVALID"],
)
def test_invalid_verification_status(
    verification_data,
    status,
):
    verification_data["status"] = status

    with pytest.raises(ValidationError):
        FencingVerificationResult(**verification_data)


@pytest.mark.parametrize(
    "field",
    [
        "write_block_confirmed",
        "persistent_fence_confirmed",
    ],
)
def test_verified_requires_confirmed_fence(
    verification_data,
    field,
):
    verification_data[field] = False

    with pytest.raises(ValidationError):
        FencingVerificationResult(**verification_data)


@pytest.mark.parametrize(
    "value",
    [None, "", "   "],
)
def test_verified_requires_evidence_reference(
    verification_data,
    value,
):
    verification_data["evidence_reference"] = value

    with pytest.raises(ValidationError):
        FencingVerificationResult(**verification_data)


def test_verified_requires_explicit_confirmation(
    verification_data,
):
    del verification_data["write_block_confirmed"]
    del verification_data["persistent_fence_confirmed"]

    with pytest.raises(ValidationError):
        FencingVerificationResult(**verification_data)


@pytest.mark.parametrize(
    "status",
    ["NOT_FENCED", "UNKNOWN"],
)
def test_unverified_cannot_claim_complete_fencing(
    verification_data,
    status,
):
    verification_data["status"] = status

    with pytest.raises(ValidationError):
        FencingVerificationResult(**verification_data)


def test_verification_cannot_predate_request(
    verification_data,
):
    verification_data["checked_at"] = (
        verification_data["request"].requested_at
        - timedelta(seconds=1)
    )

    with pytest.raises(ValidationError):
        FencingVerificationResult(**verification_data)


def test_verification_requires_timezone(verification_data):
    verification_data["checked_at"] = (
        verification_data["checked_at"].replace(tzinfo=None)
    )

    with pytest.raises(ValidationError):
        FencingVerificationResult(**verification_data)


@pytest.mark.parametrize(
    "field",
    ["verifier", "reason"],
)
@pytest.mark.parametrize(
    "value",
    ["", "   ", None, 123],
)
def test_invalid_verification_metadata(
    verification_data,
    field,
    value,
):
    verification_data[field] = value

    with pytest.raises(ValidationError):
        FencingVerificationResult(**verification_data)


def test_verification_rejects_extra_fields(
    verification_data,
):
    verification_data["promotion_authorized"] = True

    with pytest.raises(ValidationError):
        FencingVerificationResult(**verification_data)


def test_verification_result_is_frozen(verification_data):
    result = FencingVerificationResult(**verification_data)

    with pytest.raises(ValidationError):
        result.write_block_confirmed = False


def test_nested_request_is_frozen(verification_data):
    result = FencingVerificationResult(**verification_data)

    with pytest.raises(ValidationError):
        result.request.target_id = "another-target"


def test_model_round_trip(
    execution_data,
    verification_data,
):
    execution = FencingExecutionResult(**execution_data)
    verification = FencingVerificationResult(**verification_data)

    assert FencingExecutionResult.model_validate(
        execution.model_dump()
    ) == execution

    assert FencingVerificationResult.model_validate(
        verification.model_dump()
    ) == verification


def test_models_do_not_grant_promotion_authority(
    execution_data,
    verification_data,
):
    execution = FencingExecutionResult(**execution_data)
    verification = FencingVerificationResult(**verification_data)

    for result in (execution, verification):
        assert "promotion_authorized" not in result.model_dump()
        assert "execution_authorized" not in result.model_dump()
        assert not hasattr(result, "promotion_authorized")
        assert not hasattr(result, "execution_authorized")


def test_durable_roundtrip_fencingrequest(fencing_request, tmp_path):
    from datetime import timedelta
    from uuid import uuid4

    from test_durable_request_roundtrip import (
        assert_durable_roundtrip,
    )

    from app.services.recovery_execution_journal import (
        build_journal_operation,
    )

    request = fencing_request

    assert type(request).__name__ == "FencingRequest"

    operation = build_journal_operation(
        request=request,
        attempt_id=str(uuid4()),
        lock_acquired_at=(
            request.requested_at
            - timedelta(seconds=1)
        ),
    )

    assert_durable_roundtrip(
        request=request,
        operation=operation,
        tmp_path=tmp_path,
    )
