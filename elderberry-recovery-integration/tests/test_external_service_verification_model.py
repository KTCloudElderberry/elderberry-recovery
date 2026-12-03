"""Synthetic external service verification model tests."""

from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.models.external_service_verification import (
    ExternalServiceTarget,
    ExternalServiceVerificationRequest,
    ExternalServiceProbeResult,
    ExternalServiceVerificationResult,
    ExternalServiceVerificationStatus,
)


FLAGS = (
    "dns_resolution_confirmed",
    "recovery_ingress_confirmed",
    "tls_certificate_confirmed",
    "tls_hostname_confirmed",
    "application_health_confirmed",
    "origin_identity_confirmed",
    "fresh_response_confirmed",
    "redirect_free_confirmed",
)


@pytest.fixture
def service_target():
    return ExternalServiceTarget(
        service_id="service-test",
        hostname="service.example.test",
        health_path="/health",
        expected_recovery_site_id="onprem-test",
        expected_origin_id="origin-test",
        expected_http_status=200,
        cloudflare_proxied=False,
    )


@pytest.fixture
def service_request(service_target):
    return ExternalServiceVerificationRequest(
        event_id="event-001",
        incident_id="incident-001",
        operation_id="service-001",
        fencing_operation_id="fencing-001",
        promotion_operation_id="promotion-001",
        write_operation_id="write-001",
        dns_operation_id="dns-001",
        target=service_target,
        required_consecutive_successes=2,
        minimum_probe_interval_seconds=2,
        verification_window_seconds=60,
        requested_at=(
            datetime.now(timezone.utc)
            - timedelta(seconds=15)
        ),
    )


def make_probe(request, index=0, **changes):
    started_at = (
        request.requested_at
        + timedelta(seconds=1 + index * 3)
    )

    values = {
        "request": request,
        "probe_id": f"probe-{index}",
        "provider": "service-probe-test",
        "started_at": started_at,
        "checked_at": (
            started_at + timedelta(seconds=1)
        ),
        "http_status": 200,
        "observed_recovery_site_id": "onprem-test",
        "observed_origin_id": "origin-test",
        "evidence_reference": f"synthetic:probe-{index}",
        "reason": "Synthetic service evidence",
        **{name: True for name in FLAGS},
    }

    values.update(changes)

    return ExternalServiceProbeResult(**values)


def make_result(request, probes, **changes):
    values = {
        "request": request,
        "status": ExternalServiceVerificationStatus.VERIFIED,
        "verifier": "service-verifier-test",
        "checked_at": (
            request.requested_at
            + timedelta(seconds=14)
        ),
        "probes": tuple(probes),
        "reason": "Synthetic verification result",
        "evidence_reference": "synthetic:aggregate",
    }

    values.update(changes)

    return ExternalServiceVerificationResult(**values)


def test_valid_target(service_target):
    assert service_target.hostname == "service.example.test"
    assert service_target.expected_http_status == 200
    assert service_target.cloudflare_proxied is False


@pytest.mark.parametrize(
    "field,value",
    [
        ("hostname", ""),
        ("hostname", "localhost"),
        ("hostname", "127.0.0.1"),
        ("hostname", "::1"),
        ("hostname", "service.example.test."),
        ("hostname", "SERVICE.EXAMPLE.TEST"),
        ("hostname", "https://service.example.test"),
        ("hostname", "service.example.test:443"),
        ("hostname", "service.example.test/path"),
        ("hostname", "service.localhost"),
        ("health_path", "health"),
        ("health_path", "//other.example.test"),
        ("health_path", "/../health"),
        ("health_path", "/./health"),
        ("health_path", "/health?debug=1"),
        ("health_path", "/health#fragment"),
        ("health_path", "/health%2f"),
        ("expected_http_status", 199),
        ("expected_http_status", 300),
        ("expected_http_status", "200"),
        ("expected_http_status", True),
        ("cloudflare_proxied", 1),
        ("cloudflare_proxied", "false"),
        ("service_id", ""),
        ("expected_origin_id", ""),
        ("expected_recovery_site_id", ""),
    ],
)
def test_invalid_target(service_target, field, value):
    payload = service_target.model_dump()
    payload[field] = value

    with pytest.raises(ValidationError):
        ExternalServiceTarget.model_validate(payload)


def test_target_rejects_extra_field(service_target):
    payload = service_target.model_dump()
    payload["unexpected"] = True

    with pytest.raises(ValidationError):
        ExternalServiceTarget.model_validate(payload)


def test_valid_request(service_request):
    assert service_request.required_consecutive_successes == 2
    assert service_request.minimum_probe_interval_seconds == 2
    assert service_request.verification_window_seconds == 60


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", ""),
        ("incident_id", ""),
        ("operation_id", ""),
        ("required_consecutive_successes", 1),
        ("required_consecutive_successes", 11),
        ("required_consecutive_successes", True),
        ("required_consecutive_successes", "2"),
        ("minimum_probe_interval_seconds", 0),
        ("minimum_probe_interval_seconds", 61),
        ("minimum_probe_interval_seconds", "2"),
        ("verification_window_seconds", 1),
        ("verification_window_seconds", 601),
        ("verification_window_seconds", "60"),
        ("verification_window_seconds", 2),
        ("operation_id", "fencing-001"),
        ("operation_id", "promotion-001"),
        ("operation_id", "write-001"),
        ("operation_id", "dns-001"),
        ("dns_operation_id", "write-001"),
        ("promotion_operation_id", "fencing-001"),
    ],
)
def test_invalid_request(service_request, field, value):
    payload = service_request.model_dump()
    payload[field] = value

    with pytest.raises(ValidationError):
        ExternalServiceVerificationRequest.model_validate(
            payload
        )


def test_request_requires_aware_timestamp(service_request):
    payload = service_request.model_dump()

    payload["requested_at"] = (
        service_request.requested_at.replace(tzinfo=None)
    )

    with pytest.raises(ValidationError):
        ExternalServiceVerificationRequest.model_validate(
            payload
        )


def test_request_rejects_extra_field(service_request):
    payload = service_request.model_dump()
    payload["unexpected"] = True

    with pytest.raises(ValidationError):
        ExternalServiceVerificationRequest.model_validate(
            payload
        )


def test_successful_probe(service_request):
    probe = make_probe(service_request)

    assert probe.successful is True


@pytest.mark.parametrize("flag", FLAGS)
def test_each_confirmation_is_required(
    service_request,
    flag,
):
    probe = make_probe(
        service_request,
        **{flag: False},
    )

    assert probe.successful is False


@pytest.mark.parametrize("flag", FLAGS)
@pytest.mark.parametrize("value", [1, "true", None])
def test_probe_flags_are_strict(
    service_request,
    flag,
    value,
):
    with pytest.raises(ValidationError):
        make_probe(
            service_request,
            **{flag: value},
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("http_status", 500),
        ("http_status", "200"),
        ("http_status", True),
        ("observed_origin_id", "aws-origin-test"),
        ("observed_recovery_site_id", "aws-test"),
        ("observed_origin_id", None),
        ("observed_recovery_site_id", None),
        ("evidence_reference", None),
        ("evidence_reference", ""),
        ("probe_id", ""),
        ("provider", ""),
        ("reason", ""),
    ],
)
def test_invalid_success_evidence(
    service_request,
    field,
    value,
):
    with pytest.raises(ValidationError):
        make_probe(
            service_request,
            **{field: value},
        )


def test_probe_cannot_predate_request(service_request):
    with pytest.raises(ValidationError):
        make_probe(
            service_request,
            started_at=(
                service_request.requested_at
                - timedelta(seconds=1)
            ),
        )


def test_probe_timestamp_order(service_request):
    with pytest.raises(ValidationError):
        make_probe(
            service_request,
            checked_at=service_request.requested_at,
        )


def test_probe_cannot_exceed_window(service_request):
    with pytest.raises(ValidationError):
        make_probe(
            service_request,
            checked_at=(
                service_request.requested_at
                + timedelta(seconds=61)
            ),
        )


def test_probe_requires_aware_timestamp(service_request):
    with pytest.raises(ValidationError):
        make_probe(
            service_request,
            checked_at=(
                service_request.requested_at
                .replace(tzinfo=None)
            ),
        )


def test_verified_metadata(service_request):
    probes = (
        make_probe(service_request, 0),
        make_probe(service_request, 1),
    )

    result = make_result(service_request, probes)

    assert result.verified is True
    assert result.finalization_authorized is False
    assert result.lock_release_allowed is False


@pytest.mark.parametrize("count", [0, 1])
def test_insufficient_successes(service_request, count):
    probes = tuple(
        make_probe(service_request, index)
        for index in range(count)
    )

    with pytest.raises(ValidationError):
        make_result(service_request, probes)


@pytest.mark.parametrize("flag", FLAGS)
def test_failure_resets_consecutive_successes(
    service_request,
    flag,
):
    probes = (
        make_probe(service_request, 0),
        make_probe(service_request, 1),
        make_probe(
            service_request,
            2,
            **{flag: False},
        ),
        make_probe(service_request, 3),
    )

    with pytest.raises(ValidationError):
        make_result(service_request, probes)


def test_consecutive_successes_after_failure(
    service_request,
):
    probes = (
        make_probe(
            service_request,
            0,
            application_health_confirmed=False,
        ),
        make_probe(service_request, 1),
        make_probe(service_request, 2),
    )

    result = make_result(service_request, probes)

    assert result.verified is True
    assert result.finalization_authorized is False
    assert result.lock_release_allowed is False


def test_duplicate_probe_identifier(service_request):
    probes = (
        make_probe(service_request, 0),
        make_probe(
            service_request,
            1,
            probe_id="probe-0",
        ),
    )

    with pytest.raises(ValidationError):
        make_result(service_request, probes)


def test_duplicate_probe_reference(service_request):
    probes = (
        make_probe(service_request, 0),
        make_probe(
            service_request,
            1,
            evidence_reference="synthetic:probe-0",
        ),
    )

    with pytest.raises(ValidationError):
        make_result(service_request, probes)


def test_probe_provider_and_verifier_must_differ(
    service_request,
):
    probes = (
        make_probe(service_request, 0),
        make_probe(service_request, 1),
    )

    with pytest.raises(ValidationError):
        make_result(
            service_request,
            probes,
            verifier="service-probe-test",
        )


def test_probe_request_mismatch(service_request):
    payload = service_request.model_dump()
    payload["incident_id"] = "incident-other"

    other = (
        ExternalServiceVerificationRequest.model_validate(
            payload
        )
    )

    probes = (
        make_probe(service_request, 0),
        make_probe(other, 1),
    )

    with pytest.raises(ValidationError):
        make_result(service_request, probes)


def test_probe_interval_too_short(service_request):
    first = make_probe(service_request, 0)

    second = make_probe(
        service_request,
        1,
        started_at=(
            first.checked_at + timedelta(seconds=1)
        ),
        checked_at=(
            first.checked_at + timedelta(seconds=2)
        ),
    )

    with pytest.raises(ValidationError):
        make_result(
            service_request,
            (first, second),
        )


def test_reversed_probe_order(service_request):
    probes = (
        make_probe(service_request, 1),
        make_probe(service_request, 0),
    )

    with pytest.raises(ValidationError):
        make_result(service_request, probes)


def test_verification_cannot_predate_probe(
    service_request,
):
    probes = (
        make_probe(service_request, 0),
        make_probe(service_request, 1),
    )

    with pytest.raises(ValidationError):
        make_result(
            service_request,
            probes,
            checked_at=service_request.requested_at,
        )


def test_verification_window_expired(service_request):
    probes = (
        make_probe(service_request, 0),
        make_probe(service_request, 1),
    )

    with pytest.raises(ValidationError):
        make_result(
            service_request,
            probes,
            checked_at=(
                service_request.requested_at
                + timedelta(seconds=61)
            ),
        )


@pytest.mark.parametrize(
    "reference",
    [
        None,
        "",
        "synthetic:probe-0",
        "synthetic:probe-1",
    ],
)
def test_aggregate_evidence_must_be_independent(
    service_request,
    reference,
):
    probes = (
        make_probe(service_request, 0),
        make_probe(service_request, 1),
    )

    with pytest.raises(ValidationError):
        make_result(
            service_request,
            probes,
            evidence_reference=reference,
        )


@pytest.mark.parametrize(
    "status",
    [
        ExternalServiceVerificationStatus.FAILED,
        ExternalServiceVerificationStatus.UNKNOWN,
    ],
)
def test_nonverified_result_has_no_authority(
    service_request,
    status,
):
    result = make_result(
        service_request,
        (),
        status=status,
        evidence_reference=None,
    )

    assert result.verified is False
    assert result.finalization_authorized is False
    assert result.lock_release_allowed is False


def test_probe_history_limit(service_request):
    payload = service_request.model_dump()
    payload["verification_window_seconds"] = 600

    request = (
        ExternalServiceVerificationRequest.model_validate(
            payload
        )
    )

    probes = tuple(
        make_probe(request, index)
        for index in range(65)
    )

    with pytest.raises(ValidationError):
        make_result(
            request,
            probes,
            checked_at=(
                request.requested_at
                + timedelta(seconds=300)
            ),
        )


def test_models_are_frozen(service_target):
    with pytest.raises(ValidationError):
        service_target.hostname = "other.example.test"


def test_durable_roundtrip_externalserviceverificationrequest(service_request, tmp_path):
    from datetime import timedelta
    from uuid import uuid4

    from test_durable_request_roundtrip import (
        assert_durable_roundtrip,
    )

    from app.services.recovery_execution_journal import (
        build_journal_operation,
    )

    request = service_request

    assert type(request).__name__ == "ExternalServiceVerificationRequest"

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
