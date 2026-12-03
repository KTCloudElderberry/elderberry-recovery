"""Unit tests for CNPG promotion metadata.

All identifiers and evidence references are synthetic.
No infrastructure clients or databases are used.
"""

from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
    CNPGPromotionExecutionResult,
    CNPGPromotionExecutionStatus,
    CNPGPromotionVerificationResult,
    CNPGPromotionVerificationStatus,
)


BASE_TIME = datetime(
    2026, 1, 1, 0, 0, 0,
    tzinfo=timezone.utc,
)


@pytest.fixture
def request_data():
    return {
        "event_id": "event-test-001",
        "incident_id": "incident-test-001",
        "operation_id": "promotion-test-001",
        "fencing_operation_id": "fencing-test-001",
        "kubernetes_cluster_id": "synthetic-k3s",
        "namespace": "database-test",
        "cluster_name": "standby-test",
        "cluster_uid": "cluster-uid-test",
        "requested_at": BASE_TIME,
    }


@pytest.fixture
def promotion_request(request_data):
    return CNPGPromotionRequest(**request_data)


@pytest.fixture
def execution_data(promotion_request):
    return {
        "request": promotion_request,
        "status": CNPGPromotionExecutionStatus.REQUESTED,
        "executor": "synthetic-executor",
        "completed_at": BASE_TIME + timedelta(seconds=1),
        "reason": "Synthetic submission metadata",
    }


@pytest.fixture
def verification_data(promotion_request):
    return {
        "request": promotion_request,
        "status": CNPGPromotionVerificationStatus.VERIFIED,
        "verifier": "synthetic-verifier",
        "checked_at": BASE_TIME + timedelta(seconds=2),
        "reason": "Synthetic observation metadata",
        "observed_cluster_uid": promotion_request.cluster_uid,
        "observed_primary_instance": "standby-test-1",
        "primary_role_confirmed": True,
        "operator_state_confirmed": True,
        "evidence_reference": "synthetic-evidence-001",
    }


def test_valid_promotion_request(request_data):
    result = CNPGPromotionRequest(**request_data)

    assert result.event_id == request_data["event_id"]
    assert result.incident_id == request_data["incident_id"]
    assert result.operation_id == request_data["operation_id"]
    assert result.fencing_operation_id != result.operation_id
    assert result.cluster_uid == request_data["cluster_uid"]
    assert result.requested_at == BASE_TIME


@pytest.mark.parametrize(
    "field",
    [
        "event_id",
        "incident_id",
        "operation_id",
        "fencing_operation_id",
        "kubernetes_cluster_id",
        "namespace",
        "cluster_name",
        "cluster_uid",
        "requested_at",
    ],
)
def test_required_request_fields(request_data, field):
    request_data.pop(field)

    with pytest.raises(ValidationError):
        CNPGPromotionRequest(**request_data)


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", ""),
        ("event_id", "   "),
        ("event_id", 123),
        ("event_id", "x" * 129),
        ("incident_id", ""),
        ("incident_id", None),
        ("incident_id", "x" * 129),
        ("operation_id", ""),
        ("operation_id", 123),
        ("operation_id", "x" * 129),
        ("fencing_operation_id", ""),
        ("fencing_operation_id", "x" * 129),
        ("cluster_uid", ""),
        ("cluster_uid", 123),
        ("cluster_uid", "x" * 129),
        ("kubernetes_cluster_id", ""),
        ("kubernetes_cluster_id", 123),
        ("kubernetes_cluster_id", "x" * 513),
    ],
)
def test_invalid_request_identifiers(
    request_data,
    field,
    value,
):
    request_data[field] = value

    with pytest.raises(ValidationError):
        CNPGPromotionRequest(**request_data)


@pytest.mark.parametrize(
    "value",
    [
        "",
        "UPPERCASE",
        "database_test",
        "-database",
        "database-",
        "database.test",
        "database/test",
        "a" * 64,
    ],
)
def test_invalid_namespace(request_data, value):
    request_data["namespace"] = value

    with pytest.raises(ValidationError):
        CNPGPromotionRequest(**request_data)


@pytest.mark.parametrize(
    "value",
    [
        "",
        "UPPERCASE",
        "standby_test",
        "-standby",
        "standby-",
        "standby..test",
        ".standby",
        "standby.",
        "standby/test",
        "a" * 254,
    ],
)
def test_invalid_cluster_name(request_data, value):
    request_data["cluster_name"] = value

    with pytest.raises(ValidationError):
        CNPGPromotionRequest(**request_data)


def test_valid_dotted_cluster_name(request_data):
    request_data["cluster_name"] = "standby.test"

    result = CNPGPromotionRequest(**request_data)

    assert result.cluster_name == "standby.test"


def test_identifier_whitespace_normalization(request_data):
    request_data["event_id"] = "  event-test-001  "

    result = CNPGPromotionRequest(**request_data)

    assert result.event_id == "event-test-001"


def test_operation_identity_conflict(request_data):
    request_data["operation_id"] = (
        request_data["fencing_operation_id"]
    )

    with pytest.raises(
        ValidationError,
        match="Promotion and fencing operations must differ",
    ):
        CNPGPromotionRequest(**request_data)


def test_naive_request_timestamp(request_data):
    request_data["requested_at"] = (
        BASE_TIME.replace(tzinfo=None)
    )

    with pytest.raises(ValidationError):
        CNPGPromotionRequest(**request_data)


def test_request_extra_field(request_data):
    request_data["execution_authorized"] = True

    with pytest.raises(ValidationError):
        CNPGPromotionRequest(**request_data)


def test_request_is_frozen(promotion_request):
    with pytest.raises(ValidationError):
        promotion_request.cluster_uid = "changed-uid"


def test_request_serialization_roundtrip(promotion_request):
    restored = CNPGPromotionRequest.model_validate_json(
        promotion_request.model_dump_json()
    )

    assert restored == promotion_request


@pytest.mark.parametrize(
    "status",
    [
        CNPGPromotionExecutionStatus.REQUESTED,
        CNPGPromotionExecutionStatus.FAILED,
        CNPGPromotionExecutionStatus.UNKNOWN,
    ],
)
def test_valid_execution_statuses(execution_data, status):
    execution_data["status"] = status

    result = CNPGPromotionExecutionResult(**execution_data)

    assert result.status is status
    assert result.completed_at >= result.request.requested_at


@pytest.mark.parametrize(
    "status",
    [
        "COMPLETED",
        "VERIFIED",
        "SUCCESS",
        "",
        None,
    ],
)
def test_invalid_execution_status(execution_data, status):
    execution_data["status"] = status

    with pytest.raises(ValidationError):
        CNPGPromotionExecutionResult(**execution_data)


@pytest.mark.parametrize(
    "field",
    [
        "request",
        "status",
        "executor",
        "completed_at",
        "reason",
    ],
)
def test_required_execution_fields(execution_data, field):
    execution_data.pop(field)

    with pytest.raises(ValidationError):
        CNPGPromotionExecutionResult(**execution_data)


@pytest.mark.parametrize(
    "field,value",
    [
        ("executor", ""),
        ("executor", "   "),
        ("executor", 123),
        ("executor", "x" * 129),
        ("reason", ""),
        ("reason", "   "),
        ("reason", 123),
        ("reason", "x" * 1025),
    ],
)
def test_invalid_execution_metadata(
    execution_data,
    field,
    value,
):
    execution_data[field] = value

    with pytest.raises(ValidationError):
        CNPGPromotionExecutionResult(**execution_data)


def test_execution_predates_request(execution_data):
    execution_data["completed_at"] = (
        BASE_TIME - timedelta(seconds=1)
    )

    with pytest.raises(
        ValidationError,
        match="Execution result predates promotion request",
    ):
        CNPGPromotionExecutionResult(**execution_data)


def test_execution_equal_request_time(execution_data):
    execution_data["completed_at"] = BASE_TIME

    result = CNPGPromotionExecutionResult(**execution_data)

    assert result.completed_at == BASE_TIME


def test_naive_execution_timestamp(execution_data):
    execution_data["completed_at"] = (
        BASE_TIME.replace(tzinfo=None)
    )

    with pytest.raises(ValidationError):
        CNPGPromotionExecutionResult(**execution_data)


def test_execution_extra_field(execution_data):
    execution_data["promotion_completed"] = True

    with pytest.raises(ValidationError):
        CNPGPromotionExecutionResult(**execution_data)


def test_execution_is_frozen(execution_data):
    result = CNPGPromotionExecutionResult(**execution_data)

    with pytest.raises(ValidationError):
        result.status = CNPGPromotionExecutionStatus.FAILED


def test_execution_serialization_roundtrip(execution_data):
    result = CNPGPromotionExecutionResult(**execution_data)

    restored = CNPGPromotionExecutionResult.model_validate_json(
        result.model_dump_json()
    )

    assert restored == result


def test_valid_verified_observation(verification_data):
    result = CNPGPromotionVerificationResult(
        **verification_data
    )

    assert (
        result.status
        is CNPGPromotionVerificationStatus.VERIFIED
    )

    assert result.primary_role_confirmed is True
    assert result.operator_state_confirmed is True

    assert (
        result.observed_cluster_uid
        == result.request.cluster_uid
    )

    assert result.observed_primary_instance
    assert result.evidence_reference


@pytest.mark.parametrize(
    "field,value",
    [
        ("primary_role_confirmed", False),
        ("operator_state_confirmed", False),
        ("observed_cluster_uid", None),
        ("observed_primary_instance", None),
        ("evidence_reference", None),
        ("observed_cluster_uid", "different-uid"),
        ("observed_primary_instance", ""),
        ("evidence_reference", ""),
        ("evidence_reference", "x" * 513),
    ],
)
def test_incomplete_verified_observation(
    verification_data,
    field,
    value,
):
    verification_data[field] = value

    with pytest.raises(ValidationError):
        CNPGPromotionVerificationResult(
            **verification_data
        )


@pytest.mark.parametrize(
    "field",
    [
        "primary_role_confirmed",
        "operator_state_confirmed",
    ],
)
@pytest.mark.parametrize(
    "value",
    [
        1,
        0,
        "true",
        "false",
        "yes",
        None,
    ],
)
def test_strict_boolean_confirmation(
    verification_data,
    field,
    value,
):
    verification_data[field] = value

    with pytest.raises(ValidationError):
        CNPGPromotionVerificationResult(
            **verification_data
        )


@pytest.mark.parametrize(
    "status",
    [
        CNPGPromotionVerificationStatus.NOT_PROMOTED,
        CNPGPromotionVerificationStatus.UNKNOWN,
    ],
)
def test_valid_unverified_observation(
    verification_data,
    status,
):
    verification_data.update(
        status=status,
        primary_role_confirmed=False,
        operator_state_confirmed=False,
        observed_cluster_uid=None,
        observed_primary_instance=None,
        evidence_reference=None,
    )

    result = CNPGPromotionVerificationResult(
        **verification_data
    )

    assert result.status is status
    assert result.primary_role_confirmed is False
    assert result.operator_state_confirmed is False


@pytest.mark.parametrize(
    "status",
    [
        CNPGPromotionVerificationStatus.NOT_PROMOTED,
        CNPGPromotionVerificationStatus.UNKNOWN,
    ],
)
def test_unverified_cannot_claim_both_confirmations(
    verification_data,
    status,
):
    verification_data["status"] = status

    with pytest.raises(
        ValidationError,
        match="Unverified promotion cannot claim both confirmations",
    ):
        CNPGPromotionVerificationResult(
            **verification_data
        )


@pytest.mark.parametrize(
    "status",
    [
        CNPGPromotionVerificationStatus.NOT_PROMOTED,
        CNPGPromotionVerificationStatus.UNKNOWN,
    ],
)
def test_unverified_uid_mismatch(
    verification_data,
    status,
):
    verification_data.update(
        status=status,
        primary_role_confirmed=False,
        operator_state_confirmed=False,
        observed_cluster_uid="different-uid",
    )

    with pytest.raises(
        ValidationError,
        match="Observed CNPG cluster UID does not match request",
    ):
        CNPGPromotionVerificationResult(
            **verification_data
        )


@pytest.mark.parametrize(
    "status",
    [
        "REQUESTED",
        "FAILED",
        "COMPLETED",
        "",
        None,
    ],
)
def test_invalid_verification_status(
    verification_data,
    status,
):
    verification_data["status"] = status

    with pytest.raises(ValidationError):
        CNPGPromotionVerificationResult(
            **verification_data
        )


@pytest.mark.parametrize(
    "field",
    [
        "request",
        "status",
        "verifier",
        "checked_at",
        "reason",
    ],
)
def test_required_verification_fields(
    verification_data,
    field,
):
    verification_data.pop(field)

    with pytest.raises(ValidationError):
        CNPGPromotionVerificationResult(
            **verification_data
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("verifier", ""),
        ("verifier", 123),
        ("verifier", "x" * 129),
        ("reason", ""),
        ("reason", 123),
        ("reason", "x" * 1025),
        ("observed_cluster_uid", ""),
        ("observed_cluster_uid", "x" * 129),
        ("observed_primary_instance", 123),
        ("observed_primary_instance", "x" * 513),
        ("evidence_reference", 123),
    ],
)
def test_invalid_verification_metadata(
    verification_data,
    field,
    value,
):
    verification_data[field] = value

    with pytest.raises(ValidationError):
        CNPGPromotionVerificationResult(
            **verification_data
        )


def test_verification_predates_request(verification_data):
    verification_data["checked_at"] = (
        BASE_TIME - timedelta(seconds=1)
    )

    with pytest.raises(
        ValidationError,
        match="Verification predates promotion request",
    ):
        CNPGPromotionVerificationResult(
            **verification_data
        )


def test_verification_equal_request_time(verification_data):
    verification_data["checked_at"] = BASE_TIME

    result = CNPGPromotionVerificationResult(
        **verification_data
    )

    assert result.checked_at == BASE_TIME


def test_naive_verification_timestamp(verification_data):
    verification_data["checked_at"] = (
        BASE_TIME.replace(tzinfo=None)
    )

    with pytest.raises(ValidationError):
        CNPGPromotionVerificationResult(
            **verification_data
        )


def test_verification_extra_authority_field(
    verification_data,
):
    verification_data["dns_change_authorized"] = True

    with pytest.raises(ValidationError):
        CNPGPromotionVerificationResult(
            **verification_data
        )


def test_verification_is_frozen(verification_data):
    result = CNPGPromotionVerificationResult(
        **verification_data
    )

    with pytest.raises(ValidationError):
        result.primary_role_confirmed = False


def test_verification_serialization_roundtrip(
    verification_data,
):
    result = CNPGPromotionVerificationResult(
        **verification_data
    )

    restored = (
        CNPGPromotionVerificationResult.model_validate_json(
            result.model_dump_json()
        )
    )

    assert restored == result


def test_metadata_does_not_expose_execution_authority(
    verification_data,
):
    result = CNPGPromotionVerificationResult(
        **verification_data
    )

    for attribute in (
        "execution_authorized",
        "write_authorized",
        "dns_change_authorized",
        "lock_release_allowed",
    ):
        assert not hasattr(result, attribute)


def test_durable_roundtrip_cnpgpromotionrequest(promotion_request, tmp_path):
    from datetime import timedelta
    from uuid import uuid4

    from test_durable_request_roundtrip import (
        assert_durable_roundtrip,
    )

    from app.services.recovery_execution_journal import (
        build_journal_operation,
    )

    request = promotion_request

    assert type(request).__name__ == "CNPGPromotionRequest"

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
