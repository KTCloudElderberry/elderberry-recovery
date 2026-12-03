"""Independent CNPG promotion verification boundary tests.

Synthetic metadata only.
No live infrastructure observation or mutation.
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
    CNPGPromotionExecutionResult,
    CNPGPromotionExecutionStatus,
    CNPGPromotionVerificationResult,
    CNPGPromotionVerificationStatus,
)

from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)

from app.services.cnpg_promotion_verifier import (
    CNPGPromotionVerifier,
)

import app.services.cnpg_promotion_verifier as service


EXECUTOR = "synthetic-promotion-executor"
VERIFIER = "synthetic-promotion-verifier"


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
            - timedelta(seconds=5)
        ),
    )


@pytest.fixture
def execution(promotion_request):
    return CNPGPromotionExecutionResult(
        request=promotion_request,
        status=CNPGPromotionExecutionStatus.REQUESTED,
        executor=EXECUTOR,
        completed_at=(
            promotion_request.requested_at
            + timedelta(seconds=1)
        ),
        reason="Synthetic submission metadata",
    )


@pytest.fixture
def observation(promotion_request, execution):
    return CNPGPromotionVerificationResult(
        request=promotion_request,
        status=CNPGPromotionVerificationStatus.VERIFIED,
        verifier=VERIFIER,
        checked_at=(
            execution.completed_at
            + timedelta(seconds=1)
        ),
        reason="Synthetic independent observation",
        observed_cluster_uid=promotion_request.cluster_uid,
        observed_primary_instance="standby-test-1",
        primary_role_confirmed=True,
        operator_state_confirmed=True,
        evidence_reference="synthetic-evidence-001",
    )


@pytest.fixture
def verifier(config):
    return CNPGPromotionVerifier(
        config=config,
        expected_executor=EXECUTOR,
        expected_verifier=VERIFIER,
    )


def assert_unknown(result, request):
    assert isinstance(
        result,
        CNPGPromotionVerificationResult,
    )

    assert (
        result.status
        is CNPGPromotionVerificationStatus.UNKNOWN
    )

    assert result.request == request
    assert result.reason

    assert (
        result.verifier
        == "internal:cnpg-promotion-verification"
    )

    assert result.primary_role_confirmed is False
    assert result.operator_state_confirmed is False
    assert result.observed_cluster_uid is None
    assert result.observed_primary_instance is None
    assert result.evidence_reference is None
    assert result.checked_at >= request.requested_at


def test_valid_independent_observation(
    verifier,
    promotion_request,
    execution,
    observation,
):
    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=observation,
    )

    assert result == observation

    assert (
        result.status
        is CNPGPromotionVerificationStatus.VERIFIED
    )


@pytest.mark.parametrize(
    "value",
    [None, {}, "invalid", 123],
)
def test_invalid_verifier_configuration(value):
    with pytest.raises(ValueError):
        CNPGPromotionVerifier(
            config=value,
            expected_executor=EXECUTOR,
            expected_verifier=VERIFIER,
        )


@pytest.mark.parametrize(
    "field",
    ["expected_executor", "expected_verifier"],
)
@pytest.mark.parametrize(
    "value",
    [None, "", " ", " padded ", "x" * 129, 123],
)
def test_invalid_observer_identity(
    config,
    field,
    value,
):
    kwargs = {
        "config": config,
        "expected_executor": EXECUTOR,
        "expected_verifier": VERIFIER,
    }

    kwargs[field] = value

    with pytest.raises(ValueError):
        CNPGPromotionVerifier(**kwargs)


def test_same_executor_and_verifier_rejected(config):
    with pytest.raises(ValueError):
        CNPGPromotionVerifier(
            config=config,
            expected_executor=EXECUTOR,
            expected_verifier=EXECUTOR,
        )


@pytest.mark.parametrize(
    "value",
    [None, {}, True, "invalid", 123],
)
def test_invalid_request_type(
    verifier,
    execution,
    observation,
    value,
):
    with pytest.raises(ValueError):
        verifier.verify(
            request=value,
            execution=execution,
            observation=observation,
        )


def test_future_request_rejected(
    verifier,
    promotion_request,
    execution,
    observation,
):
    request = promotion_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    with pytest.raises(ValueError):
        verifier.verify(
            request=request,
            execution=execution,
            observation=observation,
        )


def test_stale_request(
    verifier,
    promotion_request,
    execution,
    observation,
):
    request = promotion_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    result = verifier.verify(
        request=request,
        execution=execution,
        observation=observation,
    )

    assert_unknown(result, request)
    assert "stale" in result.reason.lower()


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
    verifier,
    promotion_request,
    execution,
    observation,
    field,
    value,
):
    request = promotion_request.model_copy(
        update={field: value}
    )

    result = verifier.verify(
        request=request,
        execution=execution,
        observation=observation,
    )

    assert_unknown(result, request)
    assert "target mismatch" in result.reason.lower()


@pytest.mark.parametrize(
    "value",
    [None, {}, True, "REQUESTED", 123],
)
def test_missing_or_invalid_execution(
    verifier,
    promotion_request,
    observation,
    value,
):
    result = verifier.verify(
        request=promotion_request,
        execution=value,
        observation=observation,
    )

    assert_unknown(result, promotion_request)


@pytest.mark.parametrize(
    "status",
    [
        CNPGPromotionExecutionStatus.FAILED,
        CNPGPromotionExecutionStatus.UNKNOWN,
    ],
)
def test_unconfirmed_submission(
    verifier,
    promotion_request,
    execution,
    observation,
    status,
):
    supplied = execution.model_copy(
        update={"status": status}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=supplied,
        observation=observation,
    )

    assert_unknown(result, promotion_request)


def test_execution_identity_mismatch(
    verifier,
    promotion_request,
    execution,
    observation,
):
    supplied = execution.model_copy(
        update={"executor": "unexpected-executor"}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=supplied,
        observation=observation,
    )

    assert_unknown(result, promotion_request)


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
def test_execution_request_mismatch(
    verifier,
    promotion_request,
    execution,
    observation,
    field,
    value,
):
    supplied = execution.model_copy(
        update={
            "request": promotion_request.model_copy(
                update={field: value}
            )
        }
    )

    result = verifier.verify(
        request=promotion_request,
        execution=supplied,
        observation=observation,
    )

    assert_unknown(result, promotion_request)


@pytest.mark.parametrize(
    "value",
    [None, {}, True, "VERIFIED", 123],
)
def test_missing_or_invalid_observation(
    verifier,
    promotion_request,
    execution,
    value,
):
    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=value,
    )

    assert_unknown(result, promotion_request)


@pytest.mark.parametrize(
    "identity",
    [EXECUTOR, "unexpected-verifier"],
)
def test_observer_identity_mismatch(
    verifier,
    promotion_request,
    execution,
    observation,
    identity,
):
    supplied = observation.model_copy(
        update={"verifier": identity}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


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
def test_observation_request_mismatch(
    verifier,
    promotion_request,
    execution,
    observation,
    field,
    value,
):
    supplied = observation.model_copy(
        update={
            "request": promotion_request.model_copy(
                update={field: value}
            )
        }
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


@pytest.mark.parametrize(
    "field",
    [
        "primary_role_confirmed",
        "operator_state_confirmed",
    ],
)
@pytest.mark.parametrize(
    "value",
    [1, 0, "true", "false", None, [], {}],
)
def test_malformed_confirmation_types(
    verifier,
    promotion_request,
    execution,
    observation,
    field,
    value,
):
    supplied = observation.model_copy(
        update={field: value}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)

    assert (
        "confirmation types"
        in result.reason.lower()
    )


@pytest.mark.parametrize(
    "field",
    [
        "primary_role_confirmed",
        "operator_state_confirmed",
    ],
)
def test_required_confirmation_missing(
    verifier,
    promotion_request,
    execution,
    observation,
    field,
):
    supplied = observation.model_copy(
        update={field: False}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


@pytest.mark.parametrize(
    "value",
    [None, "other-uid"],
)
def test_missing_or_mismatched_observed_uid(
    verifier,
    promotion_request,
    execution,
    observation,
    value,
):
    supplied = observation.model_copy(
        update={"observed_cluster_uid": value}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


@pytest.mark.parametrize(
    "field",
    [
        "observed_primary_instance",
        "evidence_reference",
    ],
)
def test_required_evidence_missing(
    verifier,
    promotion_request,
    execution,
    observation,
    field,
):
    supplied = observation.model_copy(
        update={field: None}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


@pytest.mark.parametrize(
    "seconds",
    [-60, 60],
)
def test_stale_or_future_execution_result(
    verifier,
    promotion_request,
    execution,
    observation,
    seconds,
):
    supplied = execution.model_copy(
        update={
            "completed_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=seconds)
            )
        }
    )

    result = verifier.verify(
        request=promotion_request,
        execution=supplied,
        observation=observation,
    )

    assert_unknown(result, promotion_request)


@pytest.mark.parametrize(
    "seconds",
    [-60, 60],
)
def test_stale_or_future_observation(
    verifier,
    promotion_request,
    execution,
    observation,
    seconds,
):
    supplied = observation.model_copy(
        update={
            "checked_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=seconds)
            )
        }
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


def test_naive_observation_timestamp(
    verifier,
    promotion_request,
    execution,
    observation,
):
    supplied = observation.model_copy(
        update={"checked_at": datetime.now()}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


def test_observation_predates_request(
    verifier,
    promotion_request,
    execution,
    observation,
):
    supplied = observation.model_copy(
        update={
            "checked_at": (
                promotion_request.requested_at
                - timedelta(milliseconds=100)
            )
        }
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


def test_observation_predates_submission(
    verifier,
    promotion_request,
    execution,
    observation,
):
    supplied = observation.model_copy(
        update={
            "checked_at": (
                execution.completed_at
                - timedelta(milliseconds=100)
            )
        }
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)

    assert (
        "predates submission"
        in result.reason.lower()
    )


def test_valid_negative_observation(
    verifier,
    promotion_request,
    execution,
    observation,
):
    supplied = observation.model_copy(
        update={
            "status":
                CNPGPromotionVerificationStatus.NOT_PROMOTED,
            "primary_role_confirmed": False,
            "operator_state_confirmed": False,
            "observed_primary_instance": None,
        }
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert result == supplied

    assert (
        result.status
        is CNPGPromotionVerificationStatus.NOT_PROMOTED
    )


@pytest.mark.parametrize(
    "field",
    ["observed_cluster_uid", "evidence_reference"],
)
def test_negative_observation_missing_evidence(
    verifier,
    promotion_request,
    execution,
    observation,
    field,
):
    updates = {
        "status":
            CNPGPromotionVerificationStatus.NOT_PROMOTED,
        "primary_role_confirmed": False,
        "operator_state_confirmed": False,
        "observed_primary_instance": None,
    }

    updates[field] = None

    supplied = observation.model_copy(
        update=updates
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


@pytest.mark.parametrize(
    "status",
    [
        CNPGPromotionVerificationStatus.NOT_PROMOTED,
        CNPGPromotionVerificationStatus.UNKNOWN,
    ],
)
def test_contradictory_confirmation_status(
    verifier,
    promotion_request,
    execution,
    observation,
    status,
):
    supplied = observation.model_copy(
        update={"status": status}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


def test_unknown_observation_remains_unknown(
    verifier,
    promotion_request,
    execution,
    observation,
):
    supplied = observation.model_copy(
        update={
            "status":
                CNPGPromotionVerificationStatus.UNKNOWN,
            "primary_role_confirmed": False,
            "operator_state_confirmed": False,
        }
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


def test_corrupted_observation_status(
    verifier,
    promotion_request,
    execution,
    observation,
):
    supplied = observation.model_copy(
        update={"status": "FORGED_STATUS"}
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=supplied,
    )

    assert_unknown(result, promotion_request)


def test_execution_validator_exception(
    monkeypatch,
    verifier,
    promotion_request,
    execution,
    observation,
):
    failing_validator = Mock(
        side_effect=RuntimeError(
            "Synthetic validation failure"
        )
    )

    monkeypatch.setattr(
        service,
        "validate_cnpg_promotion_execution_result",
        failing_validator,
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=observation,
    )

    assert_unknown(result, promotion_request)
    failing_validator.assert_called_once()


def test_clock_moves_backwards(
    monkeypatch,
    verifier,
    promotion_request,
    execution,
    observation,
):
    started_at = datetime.now(timezone.utc)

    times = iter([
        started_at,
        started_at - timedelta(seconds=1),
        started_at,
    ])

    class SyntheticClockMeta(type):
        def __instancecheck__(cls, instance):
            return isinstance(instance, datetime)

    class SyntheticClock(
        datetime,
        metaclass=SyntheticClockMeta,
    ):
        @classmethod
        def now(cls, tz=None):
            return next(times)

    monkeypatch.setattr(
        service,
        "datetime",
        SyntheticClock,
    )

    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=observation,
    )

    assert_unknown(result, promotion_request)

    assert (
        "clock moved backwards"
        in result.reason.lower()
    )


def test_verified_metadata_grants_no_authority(
    verifier,
    promotion_request,
    execution,
    observation,
):
    result = verifier.verify(
        request=promotion_request,
        execution=execution,
        observation=observation,
    )

    assert (
        result.status
        is CNPGPromotionVerificationStatus.VERIFIED
    )

    for attribute in (
        "execution_authorized",
        "write_authorized",
        "dns_change_authorized",
        "next_stage_authorized",
        "lock_release_allowed",
    ):
        assert not hasattr(result, attribute)
