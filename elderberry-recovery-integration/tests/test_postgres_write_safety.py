from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)
from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionStatus,
    FencingExecutionResult,
    FencingVerificationStatus,
    FencingVerificationResult,
)
from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
    CNPGPromotionExecutionStatus,
    CNPGPromotionExecutionResult,
    CNPGPromotionVerificationStatus,
    CNPGPromotionVerificationResult,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyConfig,
    PostgresWriteSafetyGate,
    PostgresWriteSafetyStatus,
    PostgresWriteExecutionContext,
    PostgresPostPromotionEvidence,
)


@pytest.fixture
def scenario():
    now = datetime.now(timezone.utc)

    promotion_config = CNPGPromotionSafetyConfig(
        primary_target_id="aws-primary-test",
        kubernetes_cluster_id="onprem-test",
        namespace="database",
        cluster_name="standby-db",
        cluster_uid="cluster-uid-001",
        fencing_executor="fencing-executor-test",
        fencing_verifier="fencing-verifier-test",
    )

    config = PostgresWriteSafetyConfig(
        promotion_config=promotion_config,
        promotion_executor="promotion-executor-test",
        promotion_verifier="promotion-verifier-test",
        database_target_id="postgres-target-test",
        database_name="recovery_test",
        probe_schema="recovery_probe",
        probe_table="write_checks",
        observation_provider="post-promotion-provider-test",
    )

    fencing_request = FencingRequest(
        event_id="event-001",
        incident_id="incident-001",
        operation_id="fencing-001",
        target_id="aws-primary-test",
        requested_at=now - timedelta(seconds=7),
    )

    fencing_execution = FencingExecutionResult(
        request=fencing_request,
        status=FencingExecutionStatus.REQUESTED,
        executor="fencing-executor-test",
        completed_at=now - timedelta(seconds=6),
        reason="Synthetic fencing execution",
    )

    fencing_observation = FencingVerificationResult(
        request=fencing_request,
        status=FencingVerificationStatus.VERIFIED,
        verifier="fencing-verifier-test",
        checked_at=now - timedelta(seconds=5),
        reason="Synthetic fencing observation",
        evidence_reference="synthetic:fencing",
        write_block_confirmed=True,
        persistent_fence_confirmed=True,
    )

    promotion_request = CNPGPromotionRequest(
        event_id="event-001",
        incident_id="incident-001",
        operation_id="promotion-001",
        fencing_operation_id="fencing-001",
        kubernetes_cluster_id="onprem-test",
        namespace="database",
        cluster_name="standby-db",
        cluster_uid="cluster-uid-001",
        requested_at=now - timedelta(seconds=4),
    )

    promotion_execution = CNPGPromotionExecutionResult(
        request=promotion_request,
        status=CNPGPromotionExecutionStatus.REQUESTED,
        executor="promotion-executor-test",
        completed_at=now - timedelta(seconds=3),
        reason="Synthetic promotion execution",
    )

    promotion_observation = CNPGPromotionVerificationResult(
        request=promotion_request,
        status=CNPGPromotionVerificationStatus.VERIFIED,
        verifier="promotion-verifier-test",
        checked_at=now - timedelta(seconds=2),
        reason="Synthetic promotion observation",
        observed_cluster_uid="cluster-uid-001",
        observed_primary_instance="standby-db-1",
        primary_role_confirmed=True,
        operator_state_confirmed=True,
        evidence_reference="synthetic:promotion",
    )

    request = PostgresWriteRequest(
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
        requested_at=now - timedelta(seconds=1),
    )

    context = PostgresWriteExecutionContext(
        event_id=request.event_id,
        incident_id=request.incident_id,
        failure_type="SITE_OUTAGE",
        recovery_status="RECOVERING",
        incident_status="OPEN",
        lock_owner=request.event_id,
        lock_acquired_at=now - timedelta(seconds=8),
    )

    def evidence_provider(req):
        return PostgresPostPromotionEvidence(
            request=req,
            provider="post-promotion-provider-test",
            checked_at=datetime.now(timezone.utc),
            evidence_reference="synthetic:post-promotion",
            recovery_site_ready=True,
            persistent_fencing_confirmed=True,
            primary_role_confirmed=True,
            operator_state_confirmed=True,
            database_identity_confirmed=True,
            probe_target_confirmed=True,
        )

    return {
        "config": config,
        "context": context,
        "request": request,
        "fencing_execution": fencing_execution,
        "fencing_observation": fencing_observation,
        "promotion_execution": promotion_execution,
        "promotion_observation": promotion_observation,
        "evidence_provider": evidence_provider,
    }


def assess(scenario, **changes):
    gate = PostgresWriteSafetyGate(
        config=scenario["config"]
    )

    arguments = {
        "request": scenario["request"],
        "fencing_execution": scenario["fencing_execution"],
        "fencing_observation": scenario["fencing_observation"],
        "promotion_execution": scenario["promotion_execution"],
        "promotion_observation": scenario["promotion_observation"],
        "context_reader": lambda event_id: scenario["context"],
        "evidence_provider": scenario["evidence_provider"],
    }

    arguments.update(changes)
    return gate.assess(**arguments)


def assert_blocked(result):
    assert result.status == PostgresWriteSafetyStatus.BLOCKED
    assert result.reason


def test_valid_synthetic_safety_evidence(scenario):
    result = assess(scenario)
    assert result.status == PostgresWriteSafetyStatus.PASSED
    assert result.request == scenario["request"]


@pytest.mark.parametrize("field", (
    "fencing_execution",
    "fencing_observation",
    "promotion_execution",
    "promotion_observation",
    "context_reader",
    "evidence_provider",
))
def test_missing_dependency_is_blocked(scenario, field):
    assert_blocked(assess(scenario, **{field: None}))


@pytest.mark.parametrize("field,value", (
    ("event_id", "different-event"),
    ("incident_id", "different-incident"),
    ("failure_type", "RECOVERY_UNAVAILABLE"),
    ("recovery_status", "VALIDATING"),
    ("recovery_status", "HOLD"),
    ("recovery_status", "FAILED"),
    ("recovery_status", "COMPLETED"),
    ("incident_status", "CLOSED"),
    ("lock_owner", "different-event"),
    ("lock_owner", None),
    ("lock_acquired_at", None),
))
def test_invalid_execution_context(scenario, field, value):
    context = replace(
        scenario["context"],
        **{field: value},
    )

    assert_blocked(
        assess(
            scenario,
            context_reader=lambda event_id: context,
        )
    )


@pytest.mark.parametrize("field,value", (
    ("kubernetes_cluster_id", "different-kubernetes"),
    ("namespace", "different-namespace"),
    ("cluster_name", "different-cluster"),
    ("cluster_uid", "different-uid"),
    ("primary_instance", "different-primary"),
    ("database_target_id", "different-db"),
    ("database_name", "different_db"),
    ("probe_schema", "different_schema"),
    ("probe_table", "different_table"),
    ("promotion_operation_id", "different-promotion"),
    ("fencing_operation_id", "different-fencing"),
))
def test_request_identity_mismatch(scenario, field, value):
    request = scenario["request"].model_copy(
        update={field: value}
    )
    assert_blocked(assess(scenario, request=request))


@pytest.mark.parametrize("field", (
    "recovery_site_ready",
    "persistent_fencing_confirmed",
    "primary_role_confirmed",
    "operator_state_confirmed",
    "database_identity_confirmed",
    "probe_target_confirmed",
))
@pytest.mark.parametrize("value", (False, None, 1, "true"))
def test_post_promotion_evidence_must_be_strict_true(
    scenario,
    field,
    value,
):
    def provider(request):
        evidence = scenario["evidence_provider"](request)
        return replace(evidence, **{field: value})

    assert_blocked(
        assess(scenario, evidence_provider=provider)
    )


@pytest.mark.parametrize("field,value", (
    ("provider", "untrusted-provider"),
    ("evidence_reference", ""),
    ("evidence_reference", None),
))
def test_invalid_evidence_metadata(scenario, field, value):
    def provider(request):
        evidence = scenario["evidence_provider"](request)
        return replace(evidence, **{field: value})

    assert_blocked(
        assess(scenario, evidence_provider=provider)
    )


@pytest.mark.parametrize("seconds", (-60, 60))
def test_stale_or_future_evidence(scenario, seconds):
    def provider(request):
        evidence = scenario["evidence_provider"](request)
        return replace(
            evidence,
            checked_at=(
                datetime.now(timezone.utc)
                + timedelta(seconds=seconds)
            ),
        )

    assert_blocked(
        assess(scenario, evidence_provider=provider)
    )


def test_naive_evidence_timestamp(scenario):
    def provider(request):
        evidence = scenario["evidence_provider"](request)
        return replace(
            evidence,
            checked_at=datetime.now(timezone.utc).replace(
                tzinfo=None
            ),
        )

    assert_blocked(
        assess(scenario, evidence_provider=provider)
    )


def test_missing_context(scenario):
    assert_blocked(
        assess(
            scenario,
            context_reader=lambda event_id: None,
        )
    )


def test_missing_observation(scenario):
    assert_blocked(
        assess(
            scenario,
            evidence_provider=lambda request: None,
        )
    )


def test_context_reader_exception(scenario):
    def reader(event_id):
        raise RuntimeError("Synthetic context failure")

    assert_blocked(
        assess(scenario, context_reader=reader)
    )


def test_evidence_provider_exception(scenario):
    def provider(request):
        raise RuntimeError("Synthetic provider failure")

    assert_blocked(
        assess(scenario, evidence_provider=provider)
    )


def test_lock_changes_during_collection(scenario):
    contexts = iter((
        scenario["context"],
        replace(
            scenario["context"],
            lock_owner="different-event",
        ),
    ))

    assert_blocked(
        assess(
            scenario,
            context_reader=lambda event_id: next(contexts),
        )
    )


def test_incident_closes_during_collection(scenario):
    contexts = iter((
        scenario["context"],
        replace(
            scenario["context"],
            incident_status="CLOSED",
        ),
    ))

    assert_blocked(
        assess(
            scenario,
            context_reader=lambda event_id: next(contexts),
        )
    )


def test_fencing_not_confirmed(scenario):
    observation = scenario["fencing_observation"].model_copy(
        update={"persistent_fence_confirmed": False}
    )

    assert_blocked(
        assess(scenario, fencing_observation=observation)
    )


def test_promotion_not_confirmed(scenario):
    observation = scenario["promotion_observation"].model_copy(
        update={"primary_role_confirmed": False}
    )

    assert_blocked(
        assess(scenario, promotion_observation=observation)
    )


def test_expired_write_request(scenario):
    request = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    assert_blocked(assess(scenario, request=request))


def test_future_write_request(scenario):
    request = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    assert_blocked(assess(scenario, request=request))


def test_evidence_for_different_operation(scenario):
    def provider(request):
        evidence = scenario["evidence_provider"](request)
        other_request = request.model_copy(
            update={"operation_id": "different-write"}
        )

        return replace(
            evidence,
            request=other_request,
        )

    assert_blocked(
        assess(scenario, evidence_provider=provider)
    )
