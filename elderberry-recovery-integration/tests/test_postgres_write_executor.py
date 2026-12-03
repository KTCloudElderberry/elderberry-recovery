from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionResult,
    PostgresWriteExecutionStatus,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyConfig,
    PostgresWriteSafetyResult,
    PostgresWriteSafetyStatus,
)
from app.services.postgres_write_executor import (
    PostgresWriteExecutor,
    validate_postgres_write_execution_result,
)


EXECUTOR_ID = "write-executor-test"


class ForbiddenBackend:
    def __init__(self):
        self.calls = 0

    def execute(self, request):
        self.calls += 1
        raise AssertionError(
            "Write backend must not be invoked"
        )


@pytest.fixture
def config():
    promotion_config = CNPGPromotionSafetyConfig(
        primary_target_id="aws-primary-test",
        kubernetes_cluster_id="onprem-test",
        namespace="database",
        cluster_name="standby-db",
        cluster_uid="cluster-uid-001",
        fencing_executor="fencing-executor-test",
        fencing_verifier="fencing-verifier-test",
    )

    return PostgresWriteSafetyConfig(
        promotion_config=promotion_config,
        promotion_executor="promotion-executor-test",
        promotion_verifier="promotion-verifier-test",
        database_target_id="postgres-target-test",
        database_name="recovery_test",
        probe_schema="recovery_probe",
        probe_table="write_checks",
        observation_provider="post-promotion-provider-test",
    )


@pytest.fixture
def write_request():
    return PostgresWriteRequest(
        event_id="event-001",
        incident_id="incident-001",
        operation_id="write-001",
        promotion_operation_id="promotion-001",
        fencing_operation_id="fencing-001",
        kubernetes_cluster_id="onprem-test",
        namespace="database",
        cluster_name="standby-db",
        cluster_uid="cluster-uid-001",
        primary_instance="standby-db-1",
        database_target_id="postgres-target-test",
        database_name="recovery_test",
        probe_schema="recovery_probe",
        probe_table="write_checks",
        probe_token="a" * 64,
        requested_at=(
            datetime.now(timezone.utc)
            - timedelta(seconds=3)
        ),
    )


@pytest.fixture
def safety(write_request):
    return PostgresWriteSafetyResult(
        status=PostgresWriteSafetyStatus.PASSED,
        request=write_request,
        checked_at=datetime.now(timezone.utc),
        reason="Synthetic safety evidence",
    )


@pytest.fixture
def committed(write_request):
    return PostgresWriteExecutionResult(
        request=write_request,
        status=PostgresWriteExecutionStatus.COMMITTED,
        executor=EXECUTOR_ID,
        completed_at=datetime.now(timezone.utc),
        reason="Synthetic commit evidence",
        observed_database_target_id=(
            write_request.database_target_id
        ),
        observed_primary_instance=(
            write_request.primary_instance
        ),
        primary_role_confirmed=True,
        writable_transaction_confirmed=True,
        insert_confirmed=True,
        commit_confirmed=True,
        evidence_reference="synthetic:commit",
    )


def assert_failed(result):
    assert result.status == PostgresWriteExecutionStatus.FAILED
    assert result.commit_confirmed is False
    assert result.insert_confirmed is False
    assert result.reason


def assert_unknown(result):
    assert result.status == PostgresWriteExecutionStatus.UNKNOWN
    assert result.commit_confirmed is False
    assert result.reason


def execute_blocked(config, request, safety):
    backend = ForbiddenBackend()

    executor = PostgresWriteExecutor(
        config=config,
        executor_id=EXECUTOR_ID,
        backend=backend,
    )

    result = executor.execute(
        request=request,
        safety=safety,
    )

    assert backend.calls == 0
    assert_failed(result)
    return result


def validate(request, result, executor_id=EXECUTOR_ID):
    return validate_postgres_write_execution_result(
        request=request,
        result=result,
        expected_executor=executor_id,
    )


def test_passed_safety_does_not_authorize_backend(
    config,
    write_request,
    safety,
):
    result = execute_blocked(
        config,
        write_request,
        safety,
    )

    assert "authorization" in result.reason.lower()


def test_missing_backend(
    config,
    write_request,
    safety,
):
    executor = PostgresWriteExecutor(
        config=config,
        executor_id=EXECUTOR_ID,
    )

    result = executor.execute(
        request=write_request,
        safety=safety,
    )

    assert_failed(result)


@pytest.mark.parametrize("value", (
    None,
    False,
    {},
    "PASSED",
))
def test_invalid_safety_result(
    config,
    write_request,
    value,
):
    execute_blocked(config, write_request, value)


def test_blocked_safety_result(
    config,
    write_request,
    safety,
):
    blocked = replace(
        safety,
        status=PostgresWriteSafetyStatus.BLOCKED,
    )

    execute_blocked(config, write_request, blocked)


def test_forged_safety_status(
    config,
    write_request,
    safety,
):
    forged = replace(safety, status="PASSED")
    execute_blocked(config, write_request, forged)


def test_missing_safety_request(
    config,
    write_request,
    safety,
):
    invalid = replace(safety, request=None)
    execute_blocked(config, write_request, invalid)


def test_safety_for_different_operation(
    config,
    write_request,
    safety,
):
    other = write_request.model_copy(
        update={"operation_id": "different-write"}
    )

    invalid = replace(safety, request=other)
    execute_blocked(config, write_request, invalid)


@pytest.mark.parametrize("field,value", (
    ("kubernetes_cluster_id", "other-kubernetes"),
    ("namespace", "other-namespace"),
    ("cluster_name", "other-cluster"),
    ("cluster_uid", "other-uid"),
    ("database_target_id", "other-db"),
    ("database_name", "other_database"),
    ("probe_schema", "other_schema"),
    ("probe_table", "other_table"),
))
def test_wrong_execution_target(
    config,
    write_request,
    safety,
    field,
    value,
):
    changed = write_request.model_copy(
        update={field: value}
    )

    changed_safety = replace(
        safety,
        request=changed,
    )

    execute_blocked(
        config,
        changed,
        changed_safety,
    )


@pytest.mark.parametrize("seconds", (-60, 60))
def test_invalid_safety_timestamp(
    config,
    write_request,
    safety,
    seconds,
):
    invalid = replace(
        safety,
        checked_at=(
            datetime.now(timezone.utc)
            + timedelta(seconds=seconds)
        ),
    )

    execute_blocked(config, write_request, invalid)


def test_safety_before_request(
    config,
    write_request,
    safety,
):
    invalid = replace(
        safety,
        checked_at=(
            write_request.requested_at
            - timedelta(seconds=1)
        ),
    )

    execute_blocked(config, write_request, invalid)


def test_naive_safety_timestamp(
    config,
    write_request,
    safety,
):
    invalid = replace(
        safety,
        checked_at=safety.checked_at.replace(tzinfo=None),
    )

    execute_blocked(config, write_request, invalid)


@pytest.mark.parametrize("reason", (
    "",
    "   ",
    None,
    123,
))
def test_invalid_safety_reason(
    config,
    write_request,
    safety,
    reason,
):
    invalid = replace(safety, reason=reason)
    execute_blocked(config, write_request, invalid)


def test_stale_write_request(
    config,
    write_request,
    safety,
):
    stale = write_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    execute_blocked(
        config,
        stale,
        replace(safety, request=stale),
    )


def test_future_write_request(
    config,
    write_request,
    safety,
):
    backend = ForbiddenBackend()

    executor = PostgresWriteExecutor(
        config=config,
        executor_id=EXECUTOR_ID,
        backend=backend,
    )

    future = write_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    with pytest.raises(ValueError):
        executor.execute(
            request=future,
            safety=safety,
        )

    assert backend.calls == 0


@pytest.mark.parametrize("value", (
    None,
    {},
    "invalid",
    123,
))
def test_invalid_request_type(
    config,
    safety,
    value,
):
    backend = ForbiddenBackend()

    executor = PostgresWriteExecutor(
        config=config,
        executor_id=EXECUTOR_ID,
        backend=backend,
    )

    with pytest.raises(ValueError):
        executor.execute(
            request=value,
            safety=safety,
        )

    assert backend.calls == 0


@pytest.mark.parametrize("value", (
    "",
    "   ",
    None,
    123,
    "x" * 129,
    "internal:postgres-write-validation",
    "post-promotion-provider-test",
))
def test_invalid_executor_identity(config, value):
    with pytest.raises(ValueError):
        PostgresWriteExecutor(
            config=config,
            executor_id=value,
        )


def test_invalid_executor_configuration():
    with pytest.raises(ValueError):
        PostgresWriteExecutor(
            config=None,
            executor_id=EXECUTOR_ID,
        )


def test_valid_committed_metadata(
    write_request,
    committed,
):
    result = validate(write_request, committed)
    assert result == committed
    assert result.commit_confirmed is True


@pytest.mark.parametrize("value", (
    None,
    {},
    "COMMITTED",
    123,
))
def test_missing_or_invalid_execution_result(
    write_request,
    value,
):
    assert_unknown(
        validate(write_request, value)
    )


def test_wrong_execution_identity(
    write_request,
    committed,
):
    invalid = committed.model_copy(
        update={"executor": "untrusted-executor"}
    )

    assert_unknown(
        validate(write_request, invalid)
    )


@pytest.mark.parametrize("value", (
    "",
    None,
    123,
    "internal:postgres-write-validation",
))
def test_invalid_expected_executor(
    write_request,
    committed,
    value,
):
    assert_unknown(
        validate(write_request, committed, value)
    )


def test_execution_for_different_operation(
    write_request,
    committed,
):
    other = write_request.model_copy(
        update={"operation_id": "different-write"}
    )

    invalid = committed.model_copy(
        update={"request": other}
    )

    assert_unknown(
        validate(write_request, invalid)
    )


@pytest.mark.parametrize("field", (
    "primary_role_confirmed",
    "writable_transaction_confirmed",
    "insert_confirmed",
    "commit_confirmed",
))
@pytest.mark.parametrize("value", (
    False,
    None,
    1,
    "true",
))
def test_corrupted_commit_flags(
    write_request,
    committed,
    field,
    value,
):
    invalid = committed.model_copy(
        update={field: value}
    )

    assert_unknown(
        validate(write_request, invalid)
    )


@pytest.mark.parametrize("field,value", (
    ("observed_database_target_id", "other-db"),
    ("observed_primary_instance", "other-primary"),
    ("observed_database_target_id", None),
    ("observed_primary_instance", None),
    ("evidence_reference", None),
    ("evidence_reference", ""),
))
def test_invalid_commit_evidence(
    write_request,
    committed,
    field,
    value,
):
    invalid = committed.model_copy(
        update={field: value}
    )

    assert_unknown(
        validate(write_request, invalid)
    )


@pytest.mark.parametrize("seconds", (-60, 60))
def test_stale_or_future_commit_evidence(
    write_request,
    committed,
    seconds,
):
    invalid = committed.model_copy(
        update={
            "completed_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=seconds)
            )
        }
    )

    assert_unknown(
        validate(write_request, invalid)
    )


def test_naive_commit_timestamp(
    write_request,
    committed,
):
    invalid = committed.model_copy(
        update={
            "completed_at": committed.completed_at.replace(
                tzinfo=None
            )
        }
    )

    assert_unknown(
        validate(write_request, invalid)
    )


def test_commit_before_request(
    write_request,
    committed,
):
    invalid = committed.model_copy(
        update={
            "completed_at": (
                write_request.requested_at
                - timedelta(seconds=1)
            )
        }
    )

    assert_unknown(
        validate(write_request, invalid)
    )


def test_corrupted_execution_status(
    write_request,
    committed,
):
    invalid = committed.model_copy(
        update={"status": "FORGED_STATUS"}
    )

    assert_unknown(
        validate(write_request, invalid)
    )


@pytest.mark.parametrize("status", (
    PostgresWriteExecutionStatus.FAILED,
    PostgresWriteExecutionStatus.UNKNOWN,
))
def test_noncommitted_result_preserved(
    write_request,
    status,
):
    result = PostgresWriteExecutionResult(
        request=write_request,
        status=status,
        executor=EXECUTOR_ID,
        completed_at=datetime.now(timezone.utc),
        reason="Synthetic noncommitted outcome",
    )

    validated = validate(write_request, result)

    assert validated.status == status
    assert validated.commit_confirmed is False


@pytest.mark.parametrize("status", (
    PostgresWriteExecutionStatus.FAILED,
    PostgresWriteExecutionStatus.UNKNOWN,
))
def test_noncommitted_cannot_claim_commit(
    write_request,
    committed,
    status,
):
    invalid = committed.model_copy(
        update={"status": status}
    )

    assert_unknown(
        validate(write_request, invalid)
    )


def test_expired_request_result_is_unknown(
    write_request,
    committed,
):
    stale = write_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    result = committed.model_copy(
        update={"request": stale}
    )

    assert_unknown(
        validate(stale, result)
    )
