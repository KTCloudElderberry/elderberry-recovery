from unittest.mock import Mock

import pytest

from test_manual_fencing_stage_safety import (
    stage_context,
    live_context,
    reentry_context,
    atomic_context,
    context,
    payload,
)

from test_cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
    CNPGPromotionSafetyGate,
    CNPGPromotionSafetyStatus,
    TrustedInfrastructureProvider,
    RevalidationResult,
    RevalidationStatus,
    RevalidationPhase,
)

from app.services import cnpg_promotion_safety as service

from app.services.recovery_execution_journal import (
    restore_journal_request,
)


@pytest.fixture
def cnpg_context(stage_context, monkeypatch):
    c, values = stage_context

    request = values["request"]
    evidence = values["evidence"]

    operation, request_json = (
        c["journal"].load_durable_request(
            operation_id=evidence.operation.operation_id,
        )
    )

    fencing_request = restore_journal_request(
        operation=operation,
        request_json=request_json,
    )

    config = CNPGPromotionSafetyConfig(
        primary_target_id=fencing_request.target_id,
        kubernetes_cluster_id=request.kubernetes_cluster_id,
        namespace=request.namespace,
        cluster_name=request.cluster_name,
        cluster_uid=request.cluster_uid,
        fencing_executor="synthetic-fencing-executor",
        fencing_verifier="synthetic-fencing-verifier",
    )

    gate = CNPGPromotionSafetyGate(config=config)

    revalidation = Mock(
        return_value=RevalidationResult(
            status=RevalidationStatus.PASSED,
            event_id=request.event_id,
            phase=RevalidationPhase.BEFORE_PROMOTION,
            reason="Isolated revalidation result",
        )
    )

    monkeypatch.setattr(
        service,
        "revalidate_before_execution",
        revalidation,
    )

    arguments = {
        "request": request,
        "fencing_execution": None,
        "fencing_observation": None,
        "provider": TrustedInfrastructureProvider(),
        "connection": values["connection"],
        "process_lock": values["process_lock"],
        "expected_lock_acquired_at":
            evidence.operation.lock_acquired_at,
        "manual_fencing_evidence": evidence,
    }

    return gate, arguments, revalidation


def test_manual_cnpg_safety_forwarding(cnpg_context):
    gate, arguments, revalidation = cnpg_context

    result = gate.assess(**arguments)

    assert result.status is CNPGPromotionSafetyStatus.PASSED, result.reason

    revalidation.assert_called_once()

    forwarded = revalidation.call_args.kwargs

    assert forwarded["manual_fencing_evidence"] == (
        arguments["manual_fencing_evidence"]
    )

    assert forwarded["manual_request"] == (
        arguments["request"]
    )

    assert forwarded["process_lock"] is (
        arguments["process_lock"]
    )

    assert not hasattr(result, "promotion_authorized")
    assert not hasattr(result, "execution_authorized")


@pytest.mark.parametrize("field,value", [
    ("event_id", "different-event"),
    ("incident_id", "different-incident"),
    ("fencing_operation_id", "different-fencing"),
    ("cluster_uid", "different-cluster"),
])
def test_manual_cnpg_identity_mismatch(
    cnpg_context, field, value
):
    gate, arguments, revalidation = cnpg_context

    arguments["request"] = (
        arguments["request"].model_copy(
            update={field: value}
        )
    )

    result = gate.assess(**arguments)

    assert result.status is CNPGPromotionSafetyStatus.BLOCKED

    revalidation.assert_not_called()


@pytest.mark.parametrize("field", [
    "fencing_execution",
    "fencing_observation",
])
def test_conflicting_authority(cnpg_context, field):
    gate, arguments, revalidation = cnpg_context

    arguments[field] = object()

    result = gate.assess(**arguments)

    assert result.status is CNPGPromotionSafetyStatus.BLOCKED

    revalidation.assert_not_called()


@pytest.mark.parametrize("field", [
    "connection",
    "process_lock",
    "expected_lock_acquired_at",
])
def test_missing_runtime_context(cnpg_context, field):
    gate, arguments, revalidation = cnpg_context

    arguments[field] = None

    result = gate.assess(**arguments)

    assert result.status is CNPGPromotionSafetyStatus.BLOCKED

    revalidation.assert_not_called()


def test_revalidation_failure_blocks(cnpg_context):
    gate, arguments, revalidation = cnpg_context

    revalidation.return_value = RevalidationResult(
        status=RevalidationStatus.BLOCKED,
        event_id=arguments["request"].event_id,
        phase=RevalidationPhase.BEFORE_PROMOTION,
        reason="Isolated WAL rejection",
    )

    result = gate.assess(**arguments)

    assert result.status is CNPGPromotionSafetyStatus.BLOCKED

    revalidation.assert_called_once()
