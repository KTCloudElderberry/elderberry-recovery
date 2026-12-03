"""CNPG promotion executor boundary tests.

Synthetic requests and execution results only.
No real Kubernetes or PostgreSQL operations.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
    CNPGPromotionExecutionResult,
    CNPGPromotionExecutionStatus,
)

from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
    CNPGPromotionSafetyResult,
    CNPGPromotionSafetyStatus,
)

from app.services.cnpg_promotion_executor import (
    CNPGPromotionExecutor,
    validate_cnpg_promotion_execution_result,
)


@pytest.fixture
def config():
    return CNPGPromotionSafetyConfig(
        primary_target_id="synthetic-aws-primary",
        kubernetes_cluster_id="synthetic-k3s",
        namespace="database-test",
        cluster_name="standby-test",
        cluster_uid="synthetic-cluster-uid",
        fencing_executor="synthetic-fencing-executor",
        fencing_verifier="synthetic-fencing-verifier",
    )


@pytest.fixture
def promotion_request(config):
    return CNPGPromotionRequest(
        event_id="event-test-001",
        incident_id="incident-test-001",
        operation_id="promotion-test-001",
        fencing_operation_id="fencing-test-001",
        kubernetes_cluster_id=config.kubernetes_cluster_id,
        namespace=config.namespace,
        cluster_name=config.cluster_name,
        cluster_uid=config.cluster_uid,
        requested_at=(
            datetime.now(timezone.utc)
            - timedelta(seconds=2)
        ),
    )


@pytest.fixture
def safety(promotion_request):
    return CNPGPromotionSafetyResult(
        status=CNPGPromotionSafetyStatus.PASSED,
        request=promotion_request,
        checked_at=datetime.now(timezone.utc),
        reason="Synthetic safety metadata passed",
    )


@pytest.fixture
def backend():
    mock = Mock()

    mock.submit.side_effect = AssertionError(
        "Promotion backend must never be called"
    )

    return mock


@pytest.fixture
def executor(config, backend):
    return CNPGPromotionExecutor(
        config=config,
        backend=backend,
    )


@pytest.fixture
def execution_result(promotion_request):
    return CNPGPromotionExecutionResult(
        request=promotion_request,
        status=CNPGPromotionExecutionStatus.REQUESTED,
        executor="synthetic-promotion-executor",
        completed_at=datetime.now(timezone.utc),
        reason="Synthetic execution metadata",
    )


def assert_failed(result, backend):
    assert isinstance(
        result,
        CNPGPromotionExecutionResult,
    )
    assert (
        result.status
        is CNPGPromotionExecutionStatus.FAILED
    )
    assert result.reason
    backend.submit.assert_not_called()


def assert_unknown(result):
    assert isinstance(
        result,
        CNPGPromotionExecutionResult,
    )
    assert (
        result.status
        is CNPGPromotionExecutionStatus.UNKNOWN
    )
    assert result.reason


def validate(promotion_request, result):
    return validate_cnpg_promotion_execution_result(
        request=promotion_request,
        result=result,
        expected_executor="synthetic-promotion-executor",
    )


def test_valid_safety_does_not_authorize_execution(
    executor,
    promotion_request,
    safety,
    backend,
):
    result = executor.execute(
        request=promotion_request,
        safety=safety,
    )

    assert_failed(result, backend)
    assert result.request == promotion_request
    assert "authorization" in result.reason.lower()


def test_missing_backend(
    config,
    promotion_request,
    safety,
):
    executor = CNPGPromotionExecutor(
        config=config,
        backend=None,
    )

    result = executor.execute(
        request=promotion_request,
        safety=safety,
    )

    assert (
        result.status
        is CNPGPromotionExecutionStatus.FAILED
    )


@pytest.mark.parametrize(
    "value",
    [None, {}, "invalid", 123],
)
def test_invalid_executor_configuration(value):
    with pytest.raises(ValueError):
        CNPGPromotionExecutor(config=value)


@pytest.mark.parametrize(
    "value",
    [None, {}, "invalid", 123],
)
def test_invalid_request_type(
    executor,
    safety,
    backend,
    value,
):
    with pytest.raises(ValueError):
        executor.execute(
            request=value,
            safety=safety,
        )

    backend.submit.assert_not_called()


def test_future_request(
    executor,
    promotion_request,
    safety,
    backend,
):
    future_request = promotion_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    with pytest.raises(ValueError):
        executor.execute(
            request=future_request,
            safety=safety,
        )

    backend.submit.assert_not_called()


def test_stale_request(
    executor,
    promotion_request,
    safety,
    backend,
):
    old_request = promotion_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    result = executor.execute(
        request=old_request,
        safety=replace(
            safety,
            request=old_request,
        ),
    )

    assert_failed(result, backend)


@pytest.mark.parametrize(
    "field,value",
    [
        ("kubernetes_cluster_id", "other-k3s"),
        ("namespace", "other-database"),
        ("cluster_name", "other-standby"),
        ("cluster_uid", "other-uid"),
    ],
)
def test_configured_target_mismatch(
    executor,
    promotion_request,
    safety,
    backend,
    field,
    value,
):
    wrong_request = promotion_request.model_copy(
        update={field: value}
    )

    result = executor.execute(
        request=wrong_request,
        safety=replace(
            safety,
            request=wrong_request,
        ),
    )

    assert_failed(result, backend)


@pytest.mark.parametrize(
    "value",
    [None, {}, True, "PASSED"],
)
def test_missing_or_invalid_safety_result(
    executor,
    promotion_request,
    backend,
    value,
):
    result = executor.execute(
        request=promotion_request,
        safety=value,
    )

    assert_failed(result, backend)


def test_blocked_safety_result(
    executor,
    promotion_request,
    safety,
    backend,
):
    blocked = replace(
        safety,
        status=CNPGPromotionSafetyStatus.BLOCKED,
    )

    result = executor.execute(
        request=promotion_request,
        safety=blocked,
    )

    assert_failed(result, backend)


@pytest.mark.parametrize(
    "value",
    [None, {}, "invalid"],
)
def test_invalid_safety_request(
    executor,
    promotion_request,
    safety,
    backend,
    value,
):
    result = executor.execute(
        request=promotion_request,
        safety=replace(safety, request=value),
    )

    assert_failed(result, backend)


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "other-event"),
        ("incident_id", "other-incident"),
        ("operation_id", "other-promotion"),
        ("fencing_operation_id", "other-fencing"),
        ("cluster_uid", "other-uid"),
    ],
)
def test_safety_request_mismatch(
    executor,
    promotion_request,
    safety,
    backend,
    field,
    value,
):
    other_request = promotion_request.model_copy(
        update={field: value}
    )

    result = executor.execute(
        request=promotion_request,
        safety=replace(
            safety,
            request=other_request,
        ),
    )

    assert_failed(result, backend)


@pytest.mark.parametrize(
    "seconds",
    [-60, 60],
)
def test_stale_or_future_safety_timestamp(
    executor,
    promotion_request,
    safety,
    backend,
    seconds,
):
    checked_at = (
        datetime.now(timezone.utc)
        + timedelta(seconds=seconds)
    )

    result = executor.execute(
        request=promotion_request,
        safety=replace(
            safety,
            checked_at=checked_at,
        ),
    )

    assert_failed(result, backend)


def test_naive_safety_timestamp(
    executor,
    promotion_request,
    safety,
    backend,
):
    result = executor.execute(
        request=promotion_request,
        safety=replace(
            safety,
            checked_at=datetime.now(),
        ),
    )

    assert_failed(result, backend)


def test_safety_timestamp_predates_request(
    executor,
    promotion_request,
    safety,
    backend,
):
    result = executor.execute(
        request=promotion_request,
        safety=replace(
            safety,
            checked_at=(
                promotion_request.requested_at
                - timedelta(milliseconds=100)
            ),
        ),
    )

    assert_failed(result, backend)


def test_repeated_execution_remains_blocked(
    executor,
    promotion_request,
    safety,
    backend,
):
    for _ in range(3):
        result = executor.execute(
            request=promotion_request,
            safety=safety,
        )

        assert_failed(result, backend)


@pytest.mark.parametrize(
    "status",
    [
        CNPGPromotionExecutionStatus.REQUESTED,
        CNPGPromotionExecutionStatus.FAILED,
        CNPGPromotionExecutionStatus.UNKNOWN,
    ],
)
def test_valid_execution_metadata_preserves_status(
    promotion_request,
    execution_result,
    status,
):
    supplied = execution_result.model_copy(
        update={"status": status}
    )

    result = validate(
        promotion_request,
        supplied,
    )

    assert result == supplied
    assert result.status is status


@pytest.mark.parametrize(
    "value",
    [None, {}, True, "REQUESTED", 123],
)
def test_missing_or_invalid_execution_result(
    promotion_request,
    value,
):
    assert_unknown(
        validate(promotion_request, value)
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "other-event"),
        ("incident_id", "other-incident"),
        ("operation_id", "other-promotion"),
        ("fencing_operation_id", "other-fencing"),
        ("kubernetes_cluster_id", "other-k3s"),
        ("namespace", "other-database"),
        ("cluster_name", "other-standby"),
        ("cluster_uid", "other-uid"),
    ],
)
def test_execution_result_request_mismatch(
    promotion_request,
    execution_result,
    field,
    value,
):
    supplied = execution_result.model_copy(
        update={
            "request": promotion_request.model_copy(
                update={field: value}
            )
        }
    )

    assert_unknown(
        validate(promotion_request, supplied)
    )


def test_execution_result_executor_mismatch(
    promotion_request,
    execution_result,
):
    supplied = execution_result.model_copy(
        update={"executor": "unexpected-executor"}
    )

    assert_unknown(
        validate(promotion_request, supplied)
    )


@pytest.mark.parametrize(
    "seconds",
    [-60, 60],
)
def test_invalid_execution_completion_time(
    promotion_request,
    execution_result,
    seconds,
):
    supplied = execution_result.model_copy(
        update={
            "completed_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=seconds)
            )
        }
    )

    assert_unknown(
        validate(promotion_request, supplied)
    )


def test_naive_execution_completion_time(
    promotion_request,
    execution_result,
):
    supplied = execution_result.model_copy(
        update={"completed_at": datetime.now()}
    )

    assert_unknown(
        validate(promotion_request, supplied)
    )


def test_execution_completion_predates_request(
    promotion_request,
    execution_result,
):
    supplied = execution_result.model_copy(
        update={
            "completed_at": (
                promotion_request.requested_at
                - timedelta(milliseconds=100)
            )
        }
    )

    assert_unknown(
        validate(promotion_request, supplied)
    )


def test_stale_execution_request(
    promotion_request,
    execution_result,
):
    old_request = promotion_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    supplied = execution_result.model_copy(
        update={"request": old_request}
    )

    assert_unknown(
        validate(old_request, supplied)
    )


@pytest.mark.parametrize(
    "value",
    [None, "", " padded ", "x" * 129, 123],
)
def test_invalid_expected_executor(
    promotion_request,
    execution_result,
    value,
):
    with pytest.raises(ValueError):
        validate_cnpg_promotion_execution_result(
            request=promotion_request,
            result=execution_result,
            expected_executor=value,
        )


def test_corrupted_execution_status(
    promotion_request,
    execution_result,
):
    supplied = execution_result.model_copy(
        update={"status": "FORGED_STATUS"}
    )

    assert_unknown(
        validate(promotion_request, supplied)
    )


def test_requested_metadata_is_not_promotion_success(
    promotion_request,
    execution_result,
):
    result = validate(
        promotion_request,
        execution_result,
    )

    assert (
        result.status
        is CNPGPromotionExecutionStatus.REQUESTED
    )

    for attribute in (
        "promotion_verified",
        "write_authorized",
        "dns_change_authorized",
        "lock_release_allowed",
    ):
        assert not hasattr(result, attribute)
