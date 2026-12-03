"""Synthetic Cloudflare DNS transition safety tests."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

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
from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionStatus,
    PostgresWriteExecutionResult,
    PostgresWriteVerificationStatus,
    PostgresWriteVerificationResult,
)
from app.models.cloudflare_dns import (
    DNSRecordType,
    DNSRecordSnapshot,
    CloudflareDNSRequest,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyConfig,
    PostgresWriteExecutionContext,
)
from app.services.cloudflare_dns_safety import (
    CloudflareDNSSafetyConfig,
    CloudflareDNSSafetyGate,
    CloudflareDNSSafetyStatus,
    CloudflarePreTransitionEvidence,
)


SAFETY_FLAGS = (
    "recovery_site_ready",
    "persistent_fencing_confirmed",
    "primary_role_confirmed",
    "operator_state_confirmed",
    "database_identity_confirmed",
    "database_writable_confirmed",
    "recovery_ingress_ready",
    "dns_zone_identity_confirmed",
    "dns_record_identity_confirmed",
    "desired_destination_confirmed",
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

    write_config = PostgresWriteSafetyConfig(
        promotion_config=promotion_config,
        promotion_executor="promotion-executor-test",
        promotion_verifier="promotion-verifier-test",
        database_target_id="postgres-target-test",
        database_name="recovery_test",
        probe_schema="recovery_probe",
        probe_table="write_checks",
        observation_provider="post-promotion-provider-test",
    )

    previous_record = DNSRecordSnapshot(
        zone_id="a" * 32,
        record_id="b" * 32,
        name="service.example.test",
        record_type=DNSRecordType.A,
        content="192.0.2.10",
        proxied=False,
        ttl=300,
    )

    desired_record = DNSRecordSnapshot(
        **{
            **previous_record.model_dump(),
            "content": "198.51.100.20",
        }
    )

    config = CloudflareDNSSafetyConfig(
        write_config=write_config,
        write_executor="write-executor-test",
        write_verifier="write-verifier-test",
        zone_name="example.test",
        previous_record=previous_record,
        desired_record=desired_record,
        observation_provider="dns-provider-test",
    )

    fencing_request = FencingRequest(
        event_id="event-001",
        incident_id="incident-001",
        operation_id="fencing-001",
        target_id="aws-primary-test",
        requested_at=now - timedelta(seconds=10),
    )

    fencing_execution = FencingExecutionResult(
        request=fencing_request,
        status=FencingExecutionStatus.REQUESTED,
        executor="fencing-executor-test",
        completed_at=now - timedelta(seconds=9),
        reason="Synthetic fencing execution",
    )

    fencing_observation = FencingVerificationResult(
        request=fencing_request,
        status=FencingVerificationStatus.VERIFIED,
        verifier="fencing-verifier-test",
        checked_at=now - timedelta(seconds=8),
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
        requested_at=now - timedelta(seconds=7),
    )

    promotion_execution = CNPGPromotionExecutionResult(
        request=promotion_request,
        status=CNPGPromotionExecutionStatus.REQUESTED,
        executor="promotion-executor-test",
        completed_at=now - timedelta(seconds=6),
        reason="Synthetic promotion execution",
    )

    promotion_observation = CNPGPromotionVerificationResult(
        request=promotion_request,
        status=CNPGPromotionVerificationStatus.VERIFIED,
        verifier="promotion-verifier-test",
        checked_at=now - timedelta(seconds=5),
        reason="Synthetic promotion observation",
        observed_cluster_uid="cluster-uid-001",
        observed_primary_instance="standby-db-1",
        primary_role_confirmed=True,
        operator_state_confirmed=True,
        evidence_reference="synthetic:promotion",
    )

    write_request = PostgresWriteRequest(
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
        requested_at=now - timedelta(seconds=4),
    )

    write_execution = PostgresWriteExecutionResult(
        request=write_request,
        status=PostgresWriteExecutionStatus.COMMITTED,
        executor="write-executor-test",
        completed_at=now - timedelta(seconds=3),
        reason="Synthetic committed write",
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

    write_observation = PostgresWriteVerificationResult(
        request=write_request,
        status=PostgresWriteVerificationStatus.VERIFIED,
        verifier="write-verifier-test",
        checked_at=now - timedelta(seconds=2),
        reason="Synthetic independent write readback",
        observed_database_target_id=(
            write_request.database_target_id
        ),
        observed_primary_instance=(
            write_request.primary_instance
        ),
        observed_operation_id=write_request.operation_id,
        observed_probe_token=write_request.probe_token,
        primary_role_confirmed=True,
        independent_connection_confirmed=True,
        persisted_record_confirmed=True,
        evidence_reference="synthetic:independent-readback",
    )

    request = CloudflareDNSRequest(
        event_id="event-001",
        incident_id="incident-001",
        operation_id="dns-001",
        fencing_operation_id="fencing-001",
        promotion_operation_id="promotion-001",
        write_operation_id="write-001",
        zone_name="example.test",
        previous_record=previous_record,
        desired_record=desired_record,
        requested_at=now - timedelta(seconds=1),
    )

    context = PostgresWriteExecutionContext(
        event_id=request.event_id,
        incident_id=request.incident_id,
        failure_type="SITE_OUTAGE",
        recovery_status="RECOVERING",
        incident_status="OPEN",
        lock_owner=request.event_id,
        lock_acquired_at=now - timedelta(seconds=11),
    )

    def evidence_provider(req):
        return CloudflarePreTransitionEvidence(
            request=req,
            provider=config.observation_provider,
            checked_at=datetime.now(timezone.utc),
            evidence_reference="synthetic:pre-dns",
            observed_record=previous_record,
            **{name: True for name in SAFETY_FLAGS},
        )

    return {
        "config": config,
        "context": context,
        "request": request,
        "fencing_execution": fencing_execution,
        "fencing_observation": fencing_observation,
        "promotion_execution": promotion_execution,
        "promotion_observation": promotion_observation,
        "write_execution": write_execution,
        "write_observation": write_observation,
        "evidence_provider": evidence_provider,
    }


def assess(scenario, **changes):
    gate = CloudflareDNSSafetyGate(
        config=scenario["config"]
    )

    arguments = {
        "request": scenario["request"],
        "fencing_execution": scenario["fencing_execution"],
        "fencing_observation": scenario["fencing_observation"],
        "promotion_execution": scenario["promotion_execution"],
        "promotion_observation": scenario["promotion_observation"],
        "write_execution": scenario["write_execution"],
        "write_observation": scenario["write_observation"],
        "context_reader": lambda event_id: scenario["context"],
        "evidence_provider": scenario["evidence_provider"],
    }

    arguments.update(changes)
    return gate.assess(**arguments)


def assert_blocked(result):
    assert result.status is CloudflareDNSSafetyStatus.BLOCKED
    assert result.reason


def changed_evidence(scenario, **changes):
    def provider(request):
        original = scenario["evidence_provider"](request)
        return replace(original, **changes)

    return provider


def changed_context(scenario, **changes):
    context = replace(scenario["context"], **changes)
    return lambda event_id: context


def test_complete_synthetic_chain_passes(scenario):
    result = assess(scenario)

    assert result.status is CloudflareDNSSafetyStatus.PASSED
    assert result.request == scenario["request"]
    assert result.reason


@pytest.mark.parametrize(
    "field",
    [
        "fencing_execution",
        "fencing_observation",
        "promotion_execution",
        "promotion_observation",
        "write_execution",
        "write_observation",
        "context_reader",
        "evidence_provider",
    ],
)
def test_missing_dependency_blocks(scenario, field):
    assert_blocked(
        assess(scenario, **{field: None})
    )


@pytest.mark.parametrize(
    "field",
    [
        "fencing_execution",
        "fencing_observation",
        "promotion_execution",
        "promotion_observation",
        "write_execution",
        "write_observation",
    ],
)
def test_invalid_dependency_type_blocks(scenario, field):
    assert_blocked(
        assess(scenario, **{field: object()})
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "other-event"),
        ("incident_id", "other-incident"),
        ("failure_type", "RECOVERY_UNAVAILABLE"),
        ("recovery_status", "VALIDATING"),
        ("recovery_status", "HOLD"),
        ("recovery_status", "FAILED"),
        ("recovery_status", "VERIFYING"),
        ("incident_status", "CLOSED"),
        ("lock_owner", "other-event"),
        ("lock_owner", ""),
        ("lock_owner", None),
        ("lock_acquired_at", None),
    ],
)
def test_invalid_execution_context_blocks(
    scenario,
    field,
    value,
):
    assert_blocked(
        assess(
            scenario,
            context_reader=changed_context(
                scenario,
                **{field: value},
            ),
        )
    )


def test_missing_execution_context_blocks(scenario):
    assert_blocked(
        assess(
            scenario,
            context_reader=lambda event_id: None,
        )
    )


def test_invalid_execution_context_type_blocks(scenario):
    assert_blocked(
        assess(
            scenario,
            context_reader=lambda event_id: {},
        )
    )


@pytest.mark.parametrize(
    "offset",
    [1, 60],
)
def test_future_lock_timestamp_blocks(scenario, offset):
    assert_blocked(
        assess(
            scenario,
            context_reader=changed_context(
                scenario,
                lock_acquired_at=(
                    datetime.now(timezone.utc)
                    + timedelta(seconds=offset)
                ),
            ),
        )
    )


def test_naive_lock_timestamp_blocks(scenario):
    assert_blocked(
        assess(
            scenario,
            context_reader=changed_context(
                scenario,
                lock_acquired_at=datetime.now(),
            ),
        )
    )


def test_lock_acquired_after_fencing_blocks(scenario):
    assert_blocked(
        assess(
            scenario,
            context_reader=changed_context(
                scenario,
                lock_acquired_at=(
                    scenario["fencing_execution"].completed_at
                ),
            ),
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("lock_owner", "other-event"),
        ("incident_status", "CLOSED"),
        ("recovery_status", "HOLD"),
        ("incident_id", "other-incident"),
    ],
)
def test_context_change_during_collection_blocks(
    scenario,
    field,
    value,
):
    contexts = iter([
        scenario["context"],
        replace(
            scenario["context"],
            **{field: value},
        ),
    ])

    assert_blocked(
        assess(
            scenario,
            context_reader=lambda event_id: next(contexts),
        )
    )


@pytest.mark.parametrize("field", SAFETY_FLAGS)
@pytest.mark.parametrize("value", [False, None, 1, "true"])
def test_each_safety_flag_requires_exact_true(
    scenario,
    field,
    value,
):
    assert_blocked(
        assess(
            scenario,
            evidence_provider=changed_evidence(
                scenario,
                **{field: value},
            ),
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("provider", ""),
        ("provider", "other-provider"),
        ("provider", "write-executor-test"),
        ("provider", "write-verifier-test"),
        ("evidence_reference", ""),
        ("evidence_reference", " "),
        ("evidence_reference", None),
        ("evidence_reference", "x" * 513),
        ("observed_record", None),
        ("observed_record", {}),
        ("request", None),
    ],
)
def test_invalid_evidence_metadata_blocks(
    scenario,
    field,
    value,
):
    assert_blocked(
        assess(
            scenario,
            evidence_provider=changed_evidence(
                scenario,
                **{field: value},
            ),
        )
    )


def test_missing_evidence_blocks(scenario):
    assert_blocked(
        assess(
            scenario,
            evidence_provider=lambda request: None,
        )
    )


def test_invalid_evidence_type_blocks(scenario):
    assert_blocked(
        assess(
            scenario,
            evidence_provider=lambda request: {},
        )
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"content": "198.51.100.20"},
        {"content": "203.0.113.30"},
        {"record_id": "c" * 32},
        {"zone_id": "d" * 32},
        {"name": "other.example.test"},
        {"ttl": 600},
        {"proxied": True, "ttl": 1},
    ],
)
def test_observed_previous_record_mismatch_blocks(
    scenario,
    changes,
):
    record = DNSRecordSnapshot(
        **{
            **scenario["request"].previous_record.model_dump(),
            **changes,
        }
    )

    assert_blocked(
        assess(
            scenario,
            evidence_provider=changed_evidence(
                scenario,
                observed_record=record,
            ),
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "other-event"),
        ("incident_id", "other-incident"),
        ("fencing_operation_id", "other-fencing"),
        ("promotion_operation_id", "other-promotion"),
        ("write_operation_id", "other-write"),
    ],
)
def test_request_chain_mismatch_blocks(
    scenario,
    field,
    value,
):
    request = scenario["request"].model_copy(
        update={field: value}
    )

    assert_blocked(
        assess(scenario, request=request)
    )


def test_unconfigured_destination_blocks(scenario):
    desired = DNSRecordSnapshot(
        **{
            **scenario["request"].desired_record.model_dump(),
            "content": "203.0.113.30",
        }
    )

    request = scenario["request"].model_copy(
        update={"desired_record": desired}
    )

    assert_blocked(
        assess(scenario, request=request)
    )


def test_evidence_request_mismatch_blocks(scenario):
    other = scenario["request"].model_copy(
        update={"operation_id": "other-dns"}
    )

    assert_blocked(
        assess(
            scenario,
            evidence_provider=changed_evidence(
                scenario,
                request=other,
            ),
        )
    )


@pytest.mark.parametrize(
    "field,changes",
    [
        (
            "fencing_execution",
            {"status": FencingExecutionStatus.FAILED},
        ),
        (
            "fencing_observation",
            {"write_block_confirmed": False},
        ),
        (
            "fencing_observation",
            {"persistent_fence_confirmed": False},
        ),
        (
            "fencing_observation",
            {"status": FencingVerificationStatus.UNKNOWN},
        ),
        (
            "promotion_execution",
            {"status": CNPGPromotionExecutionStatus.FAILED},
        ),
        (
            "promotion_observation",
            {"primary_role_confirmed": False},
        ),
        (
            "promotion_observation",
            {"operator_state_confirmed": False},
        ),
        (
            "promotion_observation",
            {"observed_cluster_uid": "other-uid"},
        ),
        (
            "promotion_observation",
            {"status": CNPGPromotionVerificationStatus.UNKNOWN},
        ),
        (
            "write_execution",
            {"status": PostgresWriteExecutionStatus.UNKNOWN},
        ),
        (
            "write_execution",
            {"commit_confirmed": False},
        ),
        (
            "write_execution",
            {"insert_confirmed": False},
        ),
        (
            "write_execution",
            {"writable_transaction_confirmed": False},
        ),
        (
            "write_observation",
            {"persisted_record_confirmed": False},
        ),
        (
            "write_observation",
            {"independent_connection_confirmed": False},
        ),
        (
            "write_observation",
            {"observed_probe_token": "b" * 64},
        ),
        (
            "write_observation",
            {"status": PostgresWriteVerificationStatus.UNKNOWN},
        ),
    ],
)
def test_invalid_prior_stage_evidence_blocks(
    scenario,
    field,
    changes,
):
    forged = scenario[field].model_copy(update=changes)

    assert_blocked(
        assess(scenario, **{field: forged})
    )


@pytest.mark.parametrize(
    "field,identity_field",
    [
        ("fencing_execution", "executor"),
        ("fencing_observation", "verifier"),
        ("promotion_execution", "executor"),
        ("promotion_observation", "verifier"),
        ("write_execution", "executor"),
        ("write_observation", "verifier"),
    ],
)
def test_unexpected_prior_stage_identity_blocks(
    scenario,
    field,
    identity_field,
):
    forged = scenario[field].model_copy(
        update={identity_field: "unexpected-provider"}
    )

    assert_blocked(
        assess(scenario, **{field: forged})
    )


@pytest.mark.parametrize("offset", [-60, 60])
def test_invalid_dns_request_age_blocks(scenario, offset):
    request = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=offset)
            ),
        }
    )

    assert_blocked(
        assess(scenario, request=request)
    )


def test_naive_dns_request_timestamp_blocks(scenario):
    request = scenario["request"].model_copy(
        update={"requested_at": datetime.now()}
    )

    assert_blocked(
        assess(scenario, request=request)
    )


@pytest.mark.parametrize("offset", [-60, -1, 60])
def test_invalid_evidence_timestamp_blocks(
    scenario,
    offset,
):
    checked_at = (
        datetime.now(timezone.utc)
        + timedelta(seconds=offset)
    )

    assert_blocked(
        assess(
            scenario,
            evidence_provider=changed_evidence(
                scenario,
                checked_at=checked_at,
            ),
        )
    )


def test_naive_evidence_timestamp_blocks(scenario):
    assert_blocked(
        assess(
            scenario,
            evidence_provider=changed_evidence(
                scenario,
                checked_at=datetime.now(),
            ),
        )
    )


@pytest.mark.parametrize(
    "field,time_field",
    [
        ("fencing_execution", "completed_at"),
        ("fencing_observation", "checked_at"),
        ("promotion_execution", "completed_at"),
        ("promotion_observation", "checked_at"),
        ("write_execution", "completed_at"),
        ("write_observation", "checked_at"),
    ],
)
@pytest.mark.parametrize("offset", [-60, 60])
def test_invalid_prior_stage_timestamp_blocks(
    scenario,
    field,
    time_field,
    offset,
):
    forged = scenario[field].model_copy(
        update={
            time_field: (
                datetime.now(timezone.utc)
                + timedelta(seconds=offset)
            ),
        }
    )

    assert_blocked(
        assess(scenario, **{field: forged})
    )


def test_dns_request_before_write_verification_blocks(
    scenario,
):
    request = scenario["request"].model_copy(
        update={
            "requested_at": (
                scenario["write_execution"].completed_at
            ),
        }
    )

    assert_blocked(
        assess(scenario, request=request)
    )


def test_context_reader_exception_blocks(scenario):
    def failing_reader(event_id):
        raise RuntimeError("Synthetic context failure")

    assert_blocked(
        assess(
            scenario,
            context_reader=failing_reader,
        )
    )


def test_evidence_provider_exception_blocks(scenario):
    def failing_provider(request):
        raise TimeoutError("Synthetic collection timeout")

    assert_blocked(
        assess(
            scenario,
            evidence_provider=failing_provider,
        )
    )


def test_context_reread_exception_blocks(scenario):
    calls = []

    def reader(event_id):
        calls.append(event_id)

        if len(calls) == 1:
            return scenario["context"]

        raise RuntimeError("Synthetic reread failure")

    assert_blocked(
        assess(scenario, context_reader=reader)
    )


def test_unsafe_context_does_not_collect_evidence(scenario):
    calls = []

    def provider(request):
        calls.append(request)
        return scenario["evidence_provider"](request)

    assert_blocked(
        assess(
            scenario,
            context_reader=changed_context(
                scenario,
                lock_owner="other-event",
            ),
            evidence_provider=provider,
        )
    )

    assert calls == []


@pytest.mark.parametrize(
    "field",
    [
        "fencing_observation",
        "promotion_observation",
        "write_observation",
    ],
)
def test_missing_prior_verification_skips_collection(
    scenario,
    field,
):
    calls = []

    def provider(request):
        calls.append(request)
        return scenario["evidence_provider"](request)

    assert_blocked(
        assess(
            scenario,
            evidence_provider=provider,
            **{field: None},
        )
    )

    assert calls == []


@pytest.mark.parametrize(
    "changes",
    [
        {"write_executor": ""},
        {"write_verifier": ""},
        {"observation_provider": ""},
        {"write_executor": "internal:forged"},
        {"write_verifier": "write-executor-test"},
        {"observation_provider": "write-executor-test"},
        {"observation_provider": "write-verifier-test"},
        {"zone_name": "other.test"},
        {"write_config": None},
    ],
)
def test_invalid_safety_configuration_rejected(
    scenario,
    changes,
):
    with pytest.raises(ValueError):
        replace(scenario["config"], **changes)


def test_configuration_rejects_unchanged_destination(
    scenario,
):
    with pytest.raises(ValueError):
        replace(
            scenario["config"],
            desired_record=scenario["config"].previous_record,
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"record_id": "c" * 32},
        {"zone_id": "d" * 32},
        {"name": "other.example.test"},
        {"ttl": 600},
        {"proxied": True, "ttl": 1},
    ],
)
def test_configuration_rejects_record_setting_changes(
    scenario,
    changes,
):
    desired = DNSRecordSnapshot(
        **{
            **scenario["config"].desired_record.model_dump(),
            **changes,
        }
    )

    with pytest.raises(ValueError):
        replace(
            scenario["config"],
            desired_record=desired,
        )
