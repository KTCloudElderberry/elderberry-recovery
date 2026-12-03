"""Synthetic external service safety gate tests."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.models.external_service_verification import (
    ExternalServiceVerificationRequest,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyConfig,
    ExternalServiceSafetyGate,
    ExternalServiceSafetyStatus,
    ExternalServicePostTransitionEvidence,
)

from test_external_service_verification_model import (
    service_target,
)
from test_cloudflare_dns_safety import scenario
from test_cloudflare_dns_executor import (
    updated,
    EXECUTOR_ID,
)
from test_cloudflare_dns_verifier import (
    observation,
    VERIFIER_ID,
)


SAFETY_FLAGS = (
    "recovery_site_ready",
    "persistent_fencing_confirmed",
    "primary_role_confirmed",
    "operator_state_confirmed",
    "database_identity_confirmed",
    "database_writable_confirmed",
    "recovery_ingress_ready",
    "dns_record_identity_confirmed",
    "dns_configuration_confirmed",
    "expected_origin_confirmed",
)


@pytest.fixture
def service_scenario(
    scenario,
    updated,
    observation,
    service_target,
):
    dns_request = scenario["request"]

    config = ExternalServiceSafetyConfig(
        dns_config=scenario["config"],
        dns_executor=EXECUTOR_ID,
        dns_verifier=VERIFIER_ID,
        target=service_target,
        observation_provider="service-safety-test",
        probe_provider="service-probe-test",
        service_verifier="service-verifier-test",
        required_consecutive_successes=2,
        minimum_probe_interval_seconds=2,
        verification_window_seconds=60,
    )

    request = ExternalServiceVerificationRequest(
        event_id=dns_request.event_id,
        incident_id=dns_request.incident_id,
        operation_id="service-001",
        fencing_operation_id=(
            dns_request.fencing_operation_id
        ),
        promotion_operation_id=(
            dns_request.promotion_operation_id
        ),
        write_operation_id=(
            dns_request.write_operation_id
        ),
        dns_operation_id=dns_request.operation_id,
        target=service_target,
        required_consecutive_successes=2,
        minimum_probe_interval_seconds=2,
        verification_window_seconds=60,
        requested_at=datetime.now(timezone.utc),
    )

    context = replace(
        scenario["context"],
        recovery_status="VERIFYING",
    )

    return {
        "config": config,
        "request": request,
        "context": context,
        "dns_execution": updated,
        "dns_observation": observation,
    }


def make_evidence(data, request, **changes):
    config = data["config"]

    values = {
        "request": request,
        "provider": config.observation_provider,
        "checked_at": datetime.now(timezone.utc),
        "evidence_reference": "synthetic:post-dns",
        "observed_record": (
            config.dns_config.desired_record
        ),
        "observed_recovery_site_id": (
            request.target.expected_recovery_site_id
        ),
        "observed_origin_id": (
            request.target.expected_origin_id
        ),
        **{name: True for name in SAFETY_FLAGS},
    }

    values.update(changes)

    return ExternalServicePostTransitionEvidence(
        **values
    )


def assess(data, **changes):
    gate = ExternalServiceSafetyGate(
        config=data["config"]
    )

    values = {
        "request": data["request"],
        "dns_execution": data["dns_execution"],
        "dns_observation": data["dns_observation"],
        "context_reader": (
            lambda event_id: data["context"]
        ),
        "evidence_provider": (
            lambda request: make_evidence(
                data,
                request,
            )
        ),
    }

    values.update(changes)

    return gate.assess(**values)


def assert_blocked(result):
    assert (
        result.status
        is ExternalServiceSafetyStatus.BLOCKED
    )

    assert result.probe_authorized is False
    assert result.finalization_authorized is False
    assert result.lock_release_allowed is False


def test_valid_safety_metadata(service_scenario):
    result = assess(service_scenario)

    assert (
        result.status
        is ExternalServiceSafetyStatus.PASSED
    )

    assert result.request == service_scenario["request"]
    assert result.probe_authorized is False
    assert result.finalization_authorized is False
    assert result.lock_release_allowed is False


@pytest.mark.parametrize(
    "field",
    [
        "dns_execution",
        "dns_observation",
        "context_reader",
        "evidence_provider",
    ],
)
def test_missing_dependencies(
    service_scenario,
    field,
):
    assert_blocked(
        assess(
            service_scenario,
            **{field: None},
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "event-other"),
        ("incident_id", "incident-other"),
        ("failure_type", "RECOVERY_UNAVAILABLE"),
        ("incident_status", "CLOSED"),
        ("recovery_status", "DETECTED"),
        ("recovery_status", "VALIDATING"),
        ("recovery_status", "RECOVERING"),
        ("recovery_status", "HOLD"),
        ("recovery_status", "FAILED"),
        ("recovery_status", "COMPLETED"),
        ("lock_owner", None),
        ("lock_owner", "event-other"),
        ("lock_acquired_at", None),
    ],
)
def test_invalid_execution_context(
    service_scenario,
    field,
    value,
):
    context = replace(
        service_scenario["context"],
        **{field: value},
    )

    assert_blocked(
        assess(
            service_scenario,
            context_reader=lambda event_id: context,
        )
    )


def test_missing_context(service_scenario):
    assert_blocked(
        assess(
            service_scenario,
            context_reader=lambda event_id: None,
        )
    )


def test_naive_lock_timestamp(service_scenario):
    context = replace(
        service_scenario["context"],
        lock_acquired_at=(
            datetime.now().replace(tzinfo=None)
        ),
    )

    assert_blocked(
        assess(
            service_scenario,
            context_reader=lambda event_id: context,
        )
    )


def test_future_lock_timestamp(service_scenario):
    context = replace(
        service_scenario["context"],
        lock_acquired_at=(
            datetime.now(timezone.utc)
            + timedelta(seconds=10)
        ),
    )

    assert_blocked(
        assess(
            service_scenario,
            context_reader=lambda event_id: context,
        )
    )


@pytest.mark.parametrize("flag", SAFETY_FLAGS)
@pytest.mark.parametrize(
    "value",
    [False, None, 1, "true"],
)
def test_safety_flags_fail_closed(
    service_scenario,
    flag,
    value,
):
    assert_blocked(
        assess(
            service_scenario,
            evidence_provider=lambda request: (
                make_evidence(
                    service_scenario,
                    request,
                    **{flag: value},
                )
            ),
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("provider", "unexpected-provider"),
        ("provider", ""),
        ("evidence_reference", ""),
        ("evidence_reference", None),
        (
            "evidence_reference",
            "synthetic:dns-update",
        ),
        (
            "evidence_reference",
            "synthetic:dns-independent-readback",
        ),
        (
            "observed_recovery_site_id",
            "aws-test",
        ),
        (
            "observed_origin_id",
            "aws-origin-test",
        ),
        ("observed_record", None),
    ],
)
def test_invalid_post_transition_evidence(
    service_scenario,
    field,
    value,
):
    assert_blocked(
        assess(
            service_scenario,
            evidence_provider=lambda request: (
                make_evidence(
                    service_scenario,
                    request,
                    **{field: value},
                )
            ),
        )
    )


def test_old_dns_record_is_rejected(service_scenario):
    old_record = (
        service_scenario["config"]
        .dns_config.previous_record
    )

    assert_blocked(
        assess(
            service_scenario,
            evidence_provider=lambda request: (
                make_evidence(
                    service_scenario,
                    request,
                    observed_record=old_record,
                )
            ),
        )
    )


@pytest.mark.parametrize(
    "offset",
    [-31, -1, 10],
)
def test_invalid_evidence_timestamp(
    service_scenario,
    offset,
):
    assert_blocked(
        assess(
            service_scenario,
            evidence_provider=lambda request: (
                make_evidence(
                    service_scenario,
                    request,
                    checked_at=(
                        datetime.now(timezone.utc)
                        + timedelta(seconds=offset)
                    ),
                )
            ),
        )
    )


def test_naive_evidence_timestamp(service_scenario):
    assert_blocked(
        assess(
            service_scenario,
            evidence_provider=lambda request: (
                make_evidence(
                    service_scenario,
                    request,
                    checked_at=datetime.now(),
                )
            ),
        )
    )


def test_missing_evidence(service_scenario):
    assert_blocked(
        assess(
            service_scenario,
            evidence_provider=lambda request: None,
        )
    )


def test_invalid_evidence_type(service_scenario):
    assert_blocked(
        assess(
            service_scenario,
            evidence_provider=lambda request: {},
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "event-other"),
        ("incident_id", "incident-other"),
        ("fencing_operation_id", "fencing-other"),
        ("promotion_operation_id", "promotion-other"),
        ("write_operation_id", "write-other"),
        ("dns_operation_id", "dns-other"),
        ("required_consecutive_successes", 3),
        ("minimum_probe_interval_seconds", 3),
        ("verification_window_seconds", 90),
    ],
)
def test_request_chain_mismatch(
    service_scenario,
    field,
    value,
):
    request = service_scenario["request"]

    payload = request.model_dump()
    payload[field] = value

    changed = (
        ExternalServiceVerificationRequest
        .model_validate(payload)
    )

    assert_blocked(
        assess(
            service_scenario,
            request=changed,
        )
    )


def test_stale_service_request(service_scenario):
    request = service_scenario["request"]

    changed = request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=31)
            )
        }
    )

    assert_blocked(
        assess(
            service_scenario,
            request=changed,
        )
    )


def test_future_service_request(service_scenario):
    request = service_scenario["request"]

    changed = request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=10)
            )
        }
    )

    assert_blocked(
        assess(
            service_scenario,
            request=changed,
        )
    )


def test_wrong_evidence_request(service_scenario):
    request = service_scenario["request"]

    other = request.model_copy(
        update={
            "operation_id": "service-other"
        }
    )

    assert_blocked(
        assess(
            service_scenario,
            evidence_provider=lambda request: (
                make_evidence(
                    service_scenario,
                    other,
                )
            ),
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "UPDATED"),
        ("executor", "unexpected-executor"),
        ("api_success_confirmed", False),
        ("update_confirmed", False),
        ("update_confirmed", 1),
        ("observed_record", None),
    ],
)
def test_invalid_dns_execution(
    service_scenario,
    field,
    value,
):
    execution = (
        service_scenario["dns_execution"]
        .model_copy(update={field: value})
    )

    assert_blocked(
        assess(
            service_scenario,
            dns_execution=execution,
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "VERIFIED"),
        ("verifier", "unexpected-verifier"),
        ("independent_query_confirmed", False),
        ("record_identity_confirmed", False),
        ("desired_record_confirmed", False),
        ("desired_record_confirmed", 1),
        ("observed_record", None),
    ],
)
def test_invalid_dns_observation(
    service_scenario,
    field,
    value,
):
    observation = (
        service_scenario["dns_observation"]
        .model_copy(update={field: value})
    )

    assert_blocked(
        assess(
            service_scenario,
            dns_observation=observation,
        )
    )


def test_dns_observation_is_stale(service_scenario):
    observation = (
        service_scenario["dns_observation"]
        .model_copy(
            update={
                "checked_at": (
                    datetime.now(timezone.utc)
                    - timedelta(seconds=31)
                )
            }
        )
    )

    assert_blocked(
        assess(
            service_scenario,
            dns_observation=observation,
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("recovery_status", "HOLD"),
        ("incident_status", "CLOSED"),
        ("lock_owner", "event-other"),
        ("lock_owner", None),
        ("incident_id", "incident-other"),
    ],
)
def test_context_changes_during_collection(
    service_scenario,
    field,
    value,
):
    original = service_scenario["context"]

    changed = replace(
        original,
        **{field: value},
    )

    contexts = iter((original, changed))

    assert_blocked(
        assess(
            service_scenario,
            context_reader=lambda event_id: (
                next(contexts)
            ),
        )
    )


def test_context_disappears_during_collection(
    service_scenario,
):
    contexts = iter(
        (
            service_scenario["context"],
            None,
        )
    )

    assert_blocked(
        assess(
            service_scenario,
            context_reader=lambda event_id: (
                next(contexts)
            ),
        )
    )


def test_context_reader_exception(service_scenario):
    def broken_reader(event_id):
        raise RuntimeError(
            "Synthetic context failure"
        )

    assert_blocked(
        assess(
            service_scenario,
            context_reader=broken_reader,
        )
    )


def test_evidence_provider_exception(service_scenario):
    def broken_provider(request):
        raise RuntimeError(
            "Synthetic provider failure"
        )

    assert_blocked(
        assess(
            service_scenario,
            evidence_provider=broken_provider,
        )
    )


def test_blocked_context_skips_evidence_provider(
    service_scenario,
):
    calls = []

    def provider(request):
        calls.append(request)

        return make_evidence(
            service_scenario,
            request,
        )

    assert_blocked(
        assess(
            service_scenario,
            context_reader=lambda event_id: None,
            evidence_provider=provider,
        )
    )

    assert calls == []


@pytest.mark.parametrize(
    "field,value",
    [
        ("probe_provider", "service-verifier-test"),
        ("service_verifier", "service-safety-test"),
        ("observation_provider", "dns-provider-test"),
        ("probe_provider", "internal:untrusted"),
        ("probe_provider", ""),
        ("required_consecutive_successes", 1),
        ("required_consecutive_successes", True),
        ("minimum_probe_interval_seconds", 0),
        ("verification_window_seconds", 2),
    ],
)
def test_invalid_safety_configuration(
    service_scenario,
    field,
    value,
):
    with pytest.raises(ValueError):
        replace(
            service_scenario["config"],
            **{field: value},
        )


def test_wrong_configured_hostname(service_scenario):
    config = service_scenario["config"]

    target = config.target.model_copy(
        update={
            "hostname": "other.example.test"
        }
    )

    with pytest.raises(ValueError):
        replace(config, target=target)


def test_wrong_proxy_configuration(service_scenario):
    config = service_scenario["config"]

    target = config.target.model_copy(
        update={
            "cloudflare_proxied": True
        }
    )

    with pytest.raises(ValueError):
        replace(config, target=target)
