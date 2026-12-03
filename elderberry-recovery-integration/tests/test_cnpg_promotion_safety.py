"""CNPG promotion safety assessment tests.

Synthetic fencing metadata only.
Pre-promotion revalidation is replaced with a mock.
No actual infrastructure or database access is permitted.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
)

from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionResult,
    FencingExecutionStatus,
    FencingVerificationResult,
    FencingVerificationStatus,
)

from app.services import cnpg_promotion_safety as service

from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
    CNPGPromotionSafetyGate,
    CNPGPromotionSafetyStatus,
    CNPGPromotionSafetyResult,
)

from app.services.pre_execution_revalidation import (
    RevalidationPhase,
    RevalidationResult,
    RevalidationStatus,
)

from app.services.trusted_infrastructure_provider import (
    TrustedInfrastructureProvider,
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
def gate(config):
    return CNPGPromotionSafetyGate(config=config)


@pytest.fixture
def evidence(config):
    now = datetime.now(timezone.utc)

    fencing_request = FencingRequest(
        event_id="event-test-001",
        incident_id="incident-test-001",
        operation_id="fencing-test-001",
        target_id=config.primary_target_id,
        requested_at=now - timedelta(seconds=4),
    )

    execution = FencingExecutionResult(
        request=fencing_request,
        status=FencingExecutionStatus.REQUESTED,
        executor=config.fencing_executor,
        completed_at=now - timedelta(seconds=3),
        reason="Synthetic fencing submission",
    )

    observation = FencingVerificationResult(
        request=fencing_request,
        status=FencingVerificationStatus.VERIFIED,
        verifier=config.fencing_verifier,
        checked_at=now - timedelta(seconds=2),
        reason="Synthetic fencing observation",
        evidence_reference="synthetic-fence-evidence",
        write_block_confirmed=True,
        persistent_fence_confirmed=True,
    )

    request = CNPGPromotionRequest(
        event_id=fencing_request.event_id,
        incident_id=fencing_request.incident_id,
        operation_id="promotion-test-001",
        fencing_operation_id=fencing_request.operation_id,
        kubernetes_cluster_id=config.kubernetes_cluster_id,
        namespace=config.namespace,
        cluster_name=config.cluster_name,
        cluster_uid=config.cluster_uid,
        requested_at=now - timedelta(seconds=1),
    )

    return {
        "request": request,
        "fencing_execution": execution,
        "fencing_observation": observation,
        "provider": TrustedInfrastructureProvider(),
    }


@pytest.fixture(autouse=True)
def revalidation_mock(monkeypatch, evidence):
    result = RevalidationResult(
        status=RevalidationStatus.PASSED,
        event_id=evidence["request"].event_id,
        phase=RevalidationPhase.BEFORE_PROMOTION,
        reason="Synthetic revalidation passed",
    )

    mock = Mock(return_value=result)

    monkeypatch.setattr(
        service,
        "revalidate_before_execution",
        mock,
    )

    return mock


def assert_blocked(result):
    assert isinstance(result, CNPGPromotionSafetyResult)
    assert result.status is CNPGPromotionSafetyStatus.BLOCKED
    assert result.reason
    assert result.checked_at.tzinfo is not None


def test_valid_safety_metadata(
    gate,
    evidence,
    revalidation_mock,
):
    result = gate.assess(**evidence)

    assert result.status is CNPGPromotionSafetyStatus.PASSED
    assert result.request == evidence["request"]
    assert "execution authority is not granted" in result.reason

    revalidation_mock.assert_called_once_with(
        event_id=evidence["request"].event_id,
        incident_id=evidence["request"].incident_id,
        phase=RevalidationPhase.BEFORE_PROMOTION,
        provider=evidence["provider"],
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("primary_target_id", ""),
        ("primary_target_id", "x" * 513),
        ("kubernetes_cluster_id", ""),
        ("namespace", "x" * 64),
        ("cluster_name", "x" * 254),
        ("cluster_uid", ""),
        ("cluster_uid", 123),
        ("fencing_executor", " padded "),
        ("fencing_verifier", "x" * 129),
    ],
)
def test_invalid_configuration(config, field, value):
    with pytest.raises(ValueError):
        replace(config, **{field: value})


def test_fencing_executor_and_verifier_must_differ(config):
    with pytest.raises(ValueError):
        replace(
            config,
            fencing_verifier=config.fencing_executor,
        )


def test_invalid_gate_configuration():
    with pytest.raises(ValueError):
        CNPGPromotionSafetyGate(config=None)


@pytest.mark.parametrize(
    "value",
    [None, {}, "invalid", 123],
)
def test_invalid_promotion_request(
    gate,
    evidence,
    revalidation_mock,
    value,
):
    evidence["request"] = value

    assert_blocked(gate.assess(**evidence))
    revalidation_mock.assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("kubernetes_cluster_id", "other-k3s"),
        ("namespace", "other-database"),
        ("cluster_name", "other-standby"),
        ("cluster_uid", "other-uid"),
    ],
)
def test_cnpg_target_mismatch(
    gate,
    evidence,
    revalidation_mock,
    field,
    value,
):
    evidence["request"] = evidence["request"].model_copy(
        update={field: value}
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "target does not match" in result.reason
    revalidation_mock.assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("fencing_execution", None),
        ("fencing_execution", {}),
        ("fencing_observation", None),
        ("fencing_observation", {}),
        ("provider", None),
        ("provider", {}),
    ],
)
def test_missing_or_invalid_dependencies(
    gate,
    evidence,
    revalidation_mock,
    field,
    value,
):
    evidence[field] = value

    assert_blocked(gate.assess(**evidence))
    revalidation_mock.assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "other-event"),
        ("incident_id", "other-incident"),
        ("fencing_operation_id", "other-fencing"),
    ],
)
def test_fencing_operation_identity_mismatch(
    gate,
    evidence,
    revalidation_mock,
    field,
    value,
):
    evidence["request"] = evidence["request"].model_copy(
        update={field: value}
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "identity mismatch" in result.reason
    revalidation_mock.assert_not_called()


def test_primary_fencing_target_mismatch(
    gate,
    evidence,
    revalidation_mock,
):
    execution = evidence["fencing_execution"]
    observation = evidence["fencing_observation"]

    wrong_request = execution.request.model_copy(
        update={"target_id": "other-primary"}
    )

    evidence["fencing_execution"] = execution.model_copy(
        update={"request": wrong_request}
    )

    evidence["fencing_observation"] = observation.model_copy(
        update={"request": wrong_request}
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "Primary fencing target mismatch" in result.reason
    revalidation_mock.assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("write_block_confirmed", False),
        ("persistent_fence_confirmed", False),
        ("write_block_confirmed", 1),
        ("persistent_fence_confirmed", 1),
        ("write_block_confirmed", "true"),
        ("persistent_fence_confirmed", "true"),
        ("write_block_confirmed", None),
        ("persistent_fence_confirmed", None),
    ],
)
def test_fencing_confirmation_must_be_exact_true(
    gate,
    evidence,
    revalidation_mock,
    field,
    value,
):
    evidence["fencing_observation"] = (
        evidence["fencing_observation"].model_copy(
            update={field: value}
        )
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "confirmations are missing" in result.reason
    revalidation_mock.assert_not_called()


@pytest.mark.parametrize(
    "status",
    [
        FencingExecutionStatus.FAILED,
        FencingExecutionStatus.UNKNOWN,
    ],
)
def test_unsuccessful_fencing_execution(
    gate,
    evidence,
    revalidation_mock,
    status,
):
    evidence["fencing_execution"] = (
        evidence["fencing_execution"].model_copy(
            update={"status": status}
        )
    )

    assert_blocked(gate.assess(**evidence))
    revalidation_mock.assert_not_called()


@pytest.mark.parametrize(
    "status",
    [
        FencingVerificationStatus.NOT_FENCED,
        FencingVerificationStatus.UNKNOWN,
    ],
)
def test_unverified_fencing_observation(
    gate,
    evidence,
    revalidation_mock,
    status,
):
    evidence["fencing_observation"] = (
        evidence["fencing_observation"].model_copy(
            update={
                "status": status,
                "write_block_confirmed": False,
                "persistent_fence_confirmed": False,
            }
        )
    )

    assert_blocked(gate.assess(**evidence))
    revalidation_mock.assert_not_called()


def test_missing_fencing_evidence_reference(
    gate,
    evidence,
    revalidation_mock,
):
    evidence["fencing_observation"] = (
        evidence["fencing_observation"].model_copy(
            update={"evidence_reference": None}
        )
    )

    assert_blocked(gate.assess(**evidence))
    revalidation_mock.assert_not_called()


@pytest.mark.parametrize(
    "field,identity,value",
    [
        (
            "fencing_execution",
            "executor",
            "unexpected-executor",
        ),
        (
            "fencing_observation",
            "verifier",
            "unexpected-verifier",
        ),
        (
            "fencing_observation",
            "verifier",
            "synthetic-fencing-executor",
        ),
    ],
)
def test_unexpected_fencing_identity(
    gate,
    evidence,
    revalidation_mock,
    field,
    identity,
    value,
):
    evidence[field] = evidence[field].model_copy(
        update={identity: value}
    )

    assert_blocked(gate.assess(**evidence))
    revalidation_mock.assert_not_called()


@pytest.mark.parametrize(
    "seconds",
    [-60, 60],
)
def test_stale_or_future_promotion_request(
    gate,
    evidence,
    revalidation_mock,
    seconds,
):
    timestamp = (
        datetime.now(timezone.utc)
        + timedelta(seconds=seconds)
    )

    evidence["request"] = evidence["request"].model_copy(
        update={"requested_at": timestamp}
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "stale or future-dated" in result.reason
    revalidation_mock.assert_not_called()


def test_stale_fencing_evidence(
    gate,
    evidence,
    revalidation_mock,
):
    now = datetime.now(timezone.utc)

    execution = evidence["fencing_execution"]
    observation = evidence["fencing_observation"]

    old_request = execution.request.model_copy(
        update={
            "requested_at": now - timedelta(seconds=90)
        }
    )

    evidence["fencing_execution"] = execution.model_copy(
        update={
            "request": old_request,
            "completed_at": now - timedelta(seconds=89),
        }
    )

    evidence["fencing_observation"] = observation.model_copy(
        update={
            "request": old_request,
            "checked_at": now - timedelta(seconds=88),
        }
    )

    assert_blocked(gate.assess(**evidence))
    revalidation_mock.assert_not_called()


def test_promotion_predates_verified_fencing(
    gate,
    evidence,
    revalidation_mock,
):
    observation = evidence["fencing_observation"]

    evidence["request"] = evidence["request"].model_copy(
        update={
            "requested_at": (
                observation.checked_at
                - timedelta(milliseconds=100)
            )
        }
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "predates verified fencing" in result.reason
    revalidation_mock.assert_not_called()


def test_fencing_observation_predates_execution(
    gate,
    evidence,
    revalidation_mock,
):
    execution = evidence["fencing_execution"]

    evidence["fencing_observation"] = (
        evidence["fencing_observation"].model_copy(
            update={
                "checked_at": (
                    execution.completed_at
                    - timedelta(milliseconds=100)
                )
            }
        )
    )

    assert_blocked(gate.assess(**evidence))
    revalidation_mock.assert_not_called()


@pytest.mark.parametrize(
    "value",
    [None, {}, True, "PASSED"],
)
def test_invalid_revalidation_result(
    gate,
    evidence,
    revalidation_mock,
    value,
):
    revalidation_mock.return_value = value

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "Invalid pre-promotion" in result.reason
    revalidation_mock.assert_called_once()


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "different-event"),
        ("phase", RevalidationPhase.BEFORE_FENCING),
    ],
)
def test_revalidation_context_mismatch(
    gate,
    evidence,
    revalidation_mock,
    field,
    value,
):
    revalidation_mock.return_value = replace(
        revalidation_mock.return_value,
        **{field: value},
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "context mismatch" in result.reason


def test_revalidation_blocked(
    gate,
    evidence,
    revalidation_mock,
):
    revalidation_mock.return_value = replace(
        revalidation_mock.return_value,
        status=RevalidationStatus.BLOCKED,
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "revalidation did not pass" in result.reason


def test_revalidation_exception(
    gate,
    evidence,
    revalidation_mock,
):
    revalidation_mock.side_effect = RuntimeError(
        "Synthetic internal failure"
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "assessment failed" in result.reason
    assert "Synthetic internal failure" not in result.reason


def test_fencing_verifier_exception(
    gate,
    evidence,
    revalidation_mock,
    monkeypatch,
):
    mock = Mock(
        side_effect=RuntimeError(
            "Synthetic verifier failure"
        )
    )

    monkeypatch.setattr(
        gate._fencing_verifier,
        "verify",
        mock,
    )

    assert_blocked(gate.assess(**evidence))
    revalidation_mock.assert_not_called()


def test_assessment_exceeds_time_limit(
    gate,
    evidence,
    monkeypatch,
):
    clock = Mock(side_effect=[100.0, 131.0])

    monkeypatch.setattr(
        service.time,
        "monotonic",
        clock,
    )

    result = gate.assess(**evidence)

    assert_blocked(result)
    assert "exceeded time limit" in result.reason


def test_safety_pass_does_not_grant_authority(
    gate,
    evidence,
):
    result = gate.assess(**evidence)

    assert result.status is CNPGPromotionSafetyStatus.PASSED

    for attribute in (
        "execution_authorized",
        "promotion_authorized",
        "write_authorized",
        "dns_change_authorized",
        "lock_release_allowed",
    ):
        assert not hasattr(result, attribute)
