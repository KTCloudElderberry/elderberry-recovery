from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionStatus,
    PostgresWriteExecutionResult,
    PostgresWriteVerificationStatus,
    PostgresWriteVerificationResult,
)


NOW = datetime(2026, 11, 25, tzinfo=timezone.utc)


def request_data():
    return {
        "event_id": "event-001",
        "incident_id": "incident-001",
        "operation_id": "write-001",
        "promotion_operation_id": "promotion-001",
        "fencing_operation_id": "fencing-001",
        "kubernetes_cluster_id": "onprem-test",
        "namespace": "database",
        "cluster_name": "standby-db",
        "cluster_uid": "cluster-uid-001",
        "primary_instance": "standby-db-1",
        "database_target_id": "test-db-target",
        "database_name": "recovery_test",
        "probe_schema": "recovery_probe",
        "probe_table": "write_checks",
        "probe_token": "a" * 64,
        "requested_at": NOW,
    }


def make_request():
    return PostgresWriteRequest(**request_data())


def execution_data():
    request = make_request()
    return {
        "request": request,
        "status": PostgresWriteExecutionStatus.COMMITTED,
        "executor": "test-write-executor",
        "completed_at": NOW + timedelta(seconds=1),
        "reason": "Synthetic commit evidence",
        "observed_database_target_id": request.database_target_id,
        "observed_primary_instance": request.primary_instance,
        "primary_role_confirmed": True,
        "writable_transaction_confirmed": True,
        "insert_confirmed": True,
        "commit_confirmed": True,
        "evidence_reference": "synthetic:commit-001",
    }


def verification_data():
    request = make_request()
    return {
        "request": request,
        "status": PostgresWriteVerificationStatus.VERIFIED,
        "verifier": "test-independent-verifier",
        "checked_at": NOW + timedelta(seconds=2),
        "reason": "Synthetic independent readback",
        "observed_database_target_id": request.database_target_id,
        "observed_primary_instance": request.primary_instance,
        "observed_operation_id": request.operation_id,
        "observed_probe_token": request.probe_token,
        "primary_role_confirmed": True,
        "independent_connection_confirmed": True,
        "persisted_record_confirmed": True,
        "evidence_reference": "synthetic:readback-001",
    }


def test_valid_request():
    result = make_request()
    assert result.operation_id == "write-001"
    assert result.probe_token == "a" * 64


@pytest.mark.parametrize("field", tuple(request_data()))
def test_missing_request_field(field):
    data = request_data()
    del data[field]
    with pytest.raises(ValidationError):
        PostgresWriteRequest(**data)


@pytest.mark.parametrize("field", (
    "event_id",
    "incident_id",
    "operation_id",
    "promotion_operation_id",
    "fencing_operation_id",
    "kubernetes_cluster_id",
    "namespace",
    "cluster_name",
    "cluster_uid",
    "primary_instance",
    "database_target_id",
))
@pytest.mark.parametrize("value", ("", "   ", None, 123))
def test_invalid_request_identifier(field, value):
    data = request_data()
    data[field] = value
    with pytest.raises(ValidationError):
        PostgresWriteRequest(**data)


@pytest.mark.parametrize("first,second", (
    ("operation_id", "promotion_operation_id"),
    ("operation_id", "fencing_operation_id"),
    ("promotion_operation_id", "fencing_operation_id"),
))
def test_duplicate_operation_identity(first, second):
    data = request_data()
    data[first] = data[second]
    with pytest.raises(ValidationError):
        PostgresWriteRequest(**data)


@pytest.mark.parametrize("field", (
    "database_name",
    "probe_schema",
    "probe_table",
))
@pytest.mark.parametrize("value", (
    "",
    "UpperCase",
    "invalid-name",
    "1invalid",
    "two words",
    "schema.table",
    "name;other",
    "a" * 64,
    None,
    123,
))
def test_invalid_sql_identifier(field, value):
    data = request_data()
    data[field] = value
    with pytest.raises(ValidationError):
        PostgresWriteRequest(**data)


@pytest.mark.parametrize("value", (
    "",
    "a" * 63,
    "a" * 65,
    "A" * 64,
    "g" * 64,
    None,
    123,
))
def test_invalid_probe_token(value):
    data = request_data()
    data["probe_token"] = value
    with pytest.raises(ValidationError):
        PostgresWriteRequest(**data)


def test_request_requires_timezone():
    data = request_data()
    data["requested_at"] = NOW.replace(tzinfo=None)
    with pytest.raises(ValidationError):
        PostgresWriteRequest(**data)


def test_request_rejects_extra_fields():
    data = request_data()
    data["unexpected"] = True
    with pytest.raises(ValidationError):
        PostgresWriteRequest(**data)


def test_request_is_frozen():
    request = make_request()
    with pytest.raises(ValidationError):
        request.operation_id = "replacement"


def test_request_serialization_roundtrip():
    request = make_request()
    restored = PostgresWriteRequest.model_validate_json(
        request.model_dump_json()
    )
    assert restored == request


def test_valid_committed_result():
    result = PostgresWriteExecutionResult(**execution_data())
    assert result.status == PostgresWriteExecutionStatus.COMMITTED
    assert result.commit_confirmed is True


@pytest.mark.parametrize("field", (
    "primary_role_confirmed",
    "writable_transaction_confirmed",
    "insert_confirmed",
    "commit_confirmed",
))
def test_commit_requires_all_flags(field):
    data = execution_data()
    data[field] = False
    with pytest.raises(ValidationError):
        PostgresWriteExecutionResult(**data)


@pytest.mark.parametrize("field", (
    "primary_role_confirmed",
    "writable_transaction_confirmed",
    "insert_confirmed",
    "commit_confirmed",
))
@pytest.mark.parametrize("value", (1, "true", None))
def test_execution_flags_are_strict(field, value):
    data = execution_data()
    data[field] = value
    with pytest.raises(ValidationError):
        PostgresWriteExecutionResult(**data)


@pytest.mark.parametrize("field", (
    "observed_database_target_id",
    "observed_primary_instance",
    "evidence_reference",
))
def test_commit_requires_evidence(field):
    data = execution_data()
    data[field] = None
    with pytest.raises(ValidationError):
        PostgresWriteExecutionResult(**data)


@pytest.mark.parametrize("field", (
    "observed_database_target_id",
    "observed_primary_instance",
))
def test_execution_rejects_target_mismatch(field):
    data = execution_data()
    data[field] = "different-target"
    with pytest.raises(ValidationError):
        PostgresWriteExecutionResult(**data)


@pytest.mark.parametrize("status", (
    PostgresWriteExecutionStatus.FAILED,
    PostgresWriteExecutionStatus.UNKNOWN,
))
def test_noncommitted_cannot_claim_commit(status):
    data = execution_data()
    data["status"] = status
    with pytest.raises(ValidationError):
        PostgresWriteExecutionResult(**data)


@pytest.mark.parametrize("status", (
    PostgresWriteExecutionStatus.FAILED,
    PostgresWriteExecutionStatus.UNKNOWN,
))
def test_noncommitted_result_without_commit(status):
    data = execution_data()
    data.update(
        status=status,
        primary_role_confirmed=False,
        writable_transaction_confirmed=False,
        insert_confirmed=False,
        commit_confirmed=False,
        observed_database_target_id=None,
        observed_primary_instance=None,
        evidence_reference=None,
    )
    result = PostgresWriteExecutionResult(**data)
    assert result.status == status
    assert result.commit_confirmed is False


@pytest.mark.parametrize("value", (
    NOW - timedelta(seconds=1),
    NOW.replace(tzinfo=None),
))
def test_invalid_execution_time(value):
    data = execution_data()
    data["completed_at"] = value
    with pytest.raises(ValidationError):
        PostgresWriteExecutionResult(**data)


def test_execution_rejects_invalid_status():
    data = execution_data()
    data["status"] = "FORGED_STATUS"
    with pytest.raises(ValidationError):
        PostgresWriteExecutionResult(**data)


def test_execution_rejects_extra_fields():
    data = execution_data()
    data["authorized"] = True
    with pytest.raises(ValidationError):
        PostgresWriteExecutionResult(**data)


def test_execution_is_frozen():
    result = PostgresWriteExecutionResult(**execution_data())
    with pytest.raises(ValidationError):
        result.commit_confirmed = False


def test_execution_serialization_roundtrip():
    result = PostgresWriteExecutionResult(**execution_data())
    restored = PostgresWriteExecutionResult.model_validate_json(
        result.model_dump_json()
    )
    assert restored == result


def test_valid_independent_verification():
    result = PostgresWriteVerificationResult(**verification_data())
    assert result.status == PostgresWriteVerificationStatus.VERIFIED
    assert result.persisted_record_confirmed is True


@pytest.mark.parametrize("field", (
    "primary_role_confirmed",
    "independent_connection_confirmed",
    "persisted_record_confirmed",
))
def test_verified_requires_all_flags(field):
    data = verification_data()
    data[field] = False
    with pytest.raises(ValidationError):
        PostgresWriteVerificationResult(**data)


@pytest.mark.parametrize("field", (
    "primary_role_confirmed",
    "independent_connection_confirmed",
    "persisted_record_confirmed",
))
@pytest.mark.parametrize("value", (1, "true", None))
def test_verification_flags_are_strict(field, value):
    data = verification_data()
    data[field] = value
    with pytest.raises(ValidationError):
        PostgresWriteVerificationResult(**data)


@pytest.mark.parametrize("field", (
    "observed_database_target_id",
    "observed_primary_instance",
    "observed_operation_id",
    "observed_probe_token",
    "evidence_reference",
))
def test_verified_requires_evidence(field):
    data = verification_data()
    data[field] = None
    with pytest.raises(ValidationError):
        PostgresWriteVerificationResult(**data)


@pytest.mark.parametrize("field,value", (
    ("observed_database_target_id", "different-db"),
    ("observed_primary_instance", "different-primary"),
    ("observed_operation_id", "different-operation"),
    ("observed_probe_token", "b" * 64),
))
def test_verification_rejects_identity_mismatch(field, value):
    data = verification_data()
    data[field] = value
    with pytest.raises(ValidationError):
        PostgresWriteVerificationResult(**data)


@pytest.mark.parametrize("status", (
    PostgresWriteVerificationStatus.NOT_VERIFIED,
    PostgresWriteVerificationStatus.UNKNOWN,
))
def test_nonverified_cannot_claim_all_flags(status):
    data = verification_data()
    data["status"] = status
    with pytest.raises(ValidationError):
        PostgresWriteVerificationResult(**data)


@pytest.mark.parametrize("status", (
    PostgresWriteVerificationStatus.NOT_VERIFIED,
    PostgresWriteVerificationStatus.UNKNOWN,
))
def test_nonverified_result_without_evidence(status):
    data = verification_data()
    data.update(
        status=status,
        primary_role_confirmed=False,
        independent_connection_confirmed=False,
        persisted_record_confirmed=False,
        observed_database_target_id=None,
        observed_primary_instance=None,
        observed_operation_id=None,
        observed_probe_token=None,
        evidence_reference=None,
    )
    result = PostgresWriteVerificationResult(**data)
    assert result.status == status
    assert result.persisted_record_confirmed is False


@pytest.mark.parametrize("value", (
    NOW - timedelta(seconds=1),
    NOW.replace(tzinfo=None),
))
def test_invalid_verification_time(value):
    data = verification_data()
    data["checked_at"] = value
    with pytest.raises(ValidationError):
        PostgresWriteVerificationResult(**data)


def test_verification_rejects_invalid_status():
    data = verification_data()
    data["status"] = "FORGED_STATUS"
    with pytest.raises(ValidationError):
        PostgresWriteVerificationResult(**data)


def test_verification_rejects_extra_fields():
    data = verification_data()
    data["dns_authorized"] = True
    with pytest.raises(ValidationError):
        PostgresWriteVerificationResult(**data)


def test_verification_is_frozen():
    result = PostgresWriteVerificationResult(**verification_data())
    with pytest.raises(ValidationError):
        result.persisted_record_confirmed = False


def test_verification_serialization_roundtrip():
    result = PostgresWriteVerificationResult(**verification_data())
    restored = PostgresWriteVerificationResult.model_validate_json(
        result.model_dump_json()
    )
    assert restored == result


def test_durable_roundtrip_postgreswriterequest(tmp_path):
    from datetime import timedelta
    from uuid import uuid4

    from test_durable_request_roundtrip import (
        assert_durable_roundtrip,
    )

    from app.services.recovery_execution_journal import (
        build_journal_operation,
    )

    request = make_request()

    assert type(request).__name__ == "PostgresWriteRequest"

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
