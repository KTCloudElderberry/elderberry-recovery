"""Synthetic external service verifier tests.

No real DNS, HTTP, TLS, database, or infrastructure
operations are performed.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.models.external_service_verification import (
    ExternalServiceVerificationStatus,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyResult,
    ExternalServiceSafetyStatus,
)
from app.services.external_service_verifier import (
    ExternalServiceVerifier,
    INTERNAL_VERIFIER_ID,
)

import app.services.external_service_verifier as verifier_module

from test_external_service_verification_model import (
    FLAGS,
    service_target,
    service_request,
    make_probe,
)
from test_cloudflare_dns_safety import scenario
from test_cloudflare_dns_executor import updated
from test_cloudflare_dns_verifier import observation
from test_external_service_safety import service_scenario


@pytest.fixture
def verification_data(service_scenario, service_request):
    safety = ExternalServiceSafetyResult(
        status=ExternalServiceSafetyStatus.PASSED,
        request=service_request,
        checked_at=service_request.requested_at,
        reason="Synthetic service safety assessment",
    )

    return {
        "config": service_scenario["config"],
        "request": service_request,
        "safety": safety,
        "probes": (
            make_probe(service_request, 0),
            make_probe(service_request, 1),
        ),
        "evidence_reference": "synthetic:aggregate",
    }


def verify(data, **changes):
    verifier = ExternalServiceVerifier(
        config=data["config"]
    )

    values = {
        "request": data["request"],
        "safety": data["safety"],
        "probes": data["probes"],
        "evidence_reference": data["evidence_reference"],
    }

    values.update(changes)

    return verifier.verify(**values)


def assert_no_authority(result):
    assert result.finalization_authorized is False
    assert result.lock_release_allowed is False


def assert_unknown(result):
    assert result.status is ExternalServiceVerificationStatus.UNKNOWN
    assert result.verified is False
    assert result.verifier == INTERNAL_VERIFIER_ID
    assert_no_authority(result)


def assert_verified(result):
    assert result.status is ExternalServiceVerificationStatus.VERIFIED
    assert result.verified is True
    assert_no_authority(result)


def test_valid_verification(verification_data):
    result = verify(verification_data)

    assert_verified(result)
    assert result.request == verification_data["request"]
    assert result.probes == verification_data["probes"]
    assert result.verifier == "service-verifier-test"
    assert result.evidence_reference == "synthetic:aggregate"


@pytest.mark.parametrize(
    "invalid",
    [None, {}, True, "PASSED", 1],
)
def test_invalid_safety_type(verification_data, invalid):
    assert_unknown(
        verify(verification_data, safety=invalid)
    )


def test_blocked_safety(verification_data):
    safety = replace(
        verification_data["safety"],
        status=ExternalServiceSafetyStatus.BLOCKED,
    )

    assert_unknown(
        verify(verification_data, safety=safety)
    )


def test_safety_request_mismatch(verification_data):
    request = verification_data["request"].model_copy(
        update={"incident_id": "incident-other"}
    )

    safety = replace(
        verification_data["safety"],
        request=request,
    )

    assert_unknown(
        verify(verification_data, safety=safety)
    )


@pytest.mark.parametrize("offset", [-1, 120])
def test_invalid_safety_timestamp(verification_data, offset):
    request = verification_data["request"]

    safety = replace(
        verification_data["safety"],
        checked_at=(
            request.requested_at
            + timedelta(seconds=offset)
        ),
    )

    assert_unknown(
        verify(verification_data, safety=safety)
    )


def test_naive_safety_timestamp(verification_data):
    safety = replace(
        verification_data["safety"],
        checked_at=(
            verification_data["safety"]
            .checked_at.replace(tzinfo=None)
        ),
    )

    assert_unknown(
        verify(verification_data, safety=safety)
    )


@pytest.mark.parametrize("reason", ["", " ", "x" * 1025])
def test_invalid_safety_reason(verification_data, reason):
    safety = replace(
        verification_data["safety"],
        reason=reason,
    )

    assert_unknown(
        verify(verification_data, safety=safety)
    )


@pytest.mark.parametrize(
    "probes",
    [None, (), [], {}, True, "invalid"],
)
def test_invalid_probe_collection(verification_data, probes):
    assert_unknown(
        verify(verification_data, probes=probes)
    )


def test_probe_collection_limit(verification_data):
    probe = verification_data["probes"][0]

    assert_unknown(
        verify(verification_data, probes=(probe,) * 65)
    )


def test_invalid_probe_element(verification_data):
    assert_unknown(
        verify(verification_data, probes=({},))
    )


def test_insufficient_successes(verification_data):
    assert_unknown(
        verify(
            verification_data,
            probes=verification_data["probes"][:1],
        )
    )


@pytest.mark.parametrize("flag", FLAGS)
def test_failed_confirmation(verification_data, flag):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={flag: False}
    )

    assert_unknown(
        verify(verification_data, probes=(first, second))
    )


@pytest.mark.parametrize("flag", FLAGS)
@pytest.mark.parametrize("value", [1, "true", None])
def test_malformed_confirmation(
    verification_data,
    flag,
    value,
):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={flag: value}
    )

    assert_unknown(
        verify(verification_data, probes=(first, second))
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("provider", "unexpected-provider"),
        ("provider", "internal:probe"),
        ("probe_id", ""),
        ("probe_id", " probe-1"),
        ("reason", ""),
        ("reason", "x" * 1025),
        ("http_status", "200"),
        ("http_status", True),
        ("http_status", 503),
        ("observed_recovery_site_id", "aws-primary"),
        ("observed_origin_id", "wrong-origin"),
        ("evidence_reference", ""),
        ("evidence_reference", "x" * 513),
    ],
)
def test_invalid_probe_metadata(
    verification_data,
    field,
    value,
):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={field: value}
    )

    assert_unknown(
        verify(verification_data, probes=(first, second))
    )


def test_probe_request_mismatch(verification_data):
    first, second = verification_data["probes"]

    request = second.request.model_copy(
        update={"incident_id": "incident-other"}
    )

    second = second.model_copy(
        update={"request": request}
    )

    assert_unknown(
        verify(verification_data, probes=(first, second))
    )


@pytest.mark.parametrize(
    "field",
    ["probe_id", "evidence_reference"],
)
def test_duplicate_probe_metadata(verification_data, field):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={field: getattr(first, field)}
    )

    assert_unknown(
        verify(verification_data, probes=(first, second))
    )


def test_reversed_probe_order(verification_data):
    assert_unknown(
        verify(
            verification_data,
            probes=tuple(reversed(verification_data["probes"])),
        )
    )


def test_probe_interval_too_short(verification_data):
    first, second = verification_data["probes"]

    started_at = first.checked_at + timedelta(seconds=1)

    second = second.model_copy(
        update={
            "started_at": started_at,
            "checked_at": started_at + timedelta(seconds=1),
        }
    )

    assert_unknown(
        verify(verification_data, probes=(first, second))
    )


def test_probe_predates_safety(verification_data):
    first = verification_data["probes"][0]

    safety = replace(
        verification_data["safety"],
        checked_at=(
            first.started_at + timedelta(milliseconds=100)
        ),
    )

    assert_unknown(
        verify(verification_data, safety=safety)
    )


@pytest.mark.parametrize("field", ["started_at", "checked_at"])
def test_naive_probe_timestamp(verification_data, field):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={
            field: getattr(second, field).replace(tzinfo=None)
        }
    )

    assert_unknown(
        verify(verification_data, probes=(first, second))
    )


def test_future_probe(verification_data):
    first, second = verification_data["probes"]

    started_at = datetime.now(timezone.utc) + timedelta(seconds=5)

    second = second.model_copy(
        update={
            "started_at": started_at,
            "checked_at": started_at + timedelta(seconds=1),
        }
    )

    assert_unknown(
        verify(verification_data, probes=(first, second))
    )


@pytest.mark.parametrize(
    "reference",
    [
        None,
        "",
        " ",
        "x" * 513,
        "synthetic:probe-0",
        "synthetic:probe-1",
        123,
    ],
)
def test_invalid_aggregate_reference(
    verification_data,
    reference,
):
    assert_unknown(
        verify(verification_data, evidence_reference=reference)
    )


def test_configuration_mismatch(verification_data):
    request = verification_data["request"].model_copy(
        update={"required_consecutive_successes": 3}
    )

    assert_unknown(
        verify(verification_data, request=request)
    )


def test_failure_resets_success_streak(verification_data):
    request = verification_data["request"]

    probes = (
        make_probe(request, 0),
        make_probe(
            request,
            1,
            application_health_confirmed=False,
        ),
        make_probe(request, 2),
    )

    assert_unknown(
        verify(verification_data, probes=probes)
    )


def test_trailing_success_streak(verification_data):
    request = verification_data["request"]

    probes = (
        make_probe(
            request,
            0,
            application_health_confirmed=False,
        ),
        make_probe(request, 1),
        make_probe(request, 2),
    )

    assert_verified(
        verify(verification_data, probes=probes)
    )


def historical_data(data, age):
    request = data["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=age)
            )
        }
    )

    safety = replace(
        data["safety"],
        request=request,
        checked_at=request.requested_at,
    )

    return {
        **data,
        "request": request,
        "safety": safety,
    }


def timed_probe(request, index, offset, **changes):
    started_at = (
        request.requested_at
        + timedelta(seconds=offset)
    )

    return make_probe(
        request,
        index,
        started_at=started_at,
        checked_at=started_at + timedelta(seconds=1),
        **changes,
    )


def test_stale_final_probe(verification_data):
    data = historical_data(verification_data, age=45)
    request = data["request"]

    probes = (
        make_probe(request, 0),
        make_probe(request, 1),
    )

    assert_unknown(
        verify(data, probes=probes)
    )


def test_historical_probe_with_fresh_final_probe(
    verification_data,
):
    data = historical_data(verification_data, age=45)
    request = data["request"]

    probes = (
        timed_probe(request, 0, 1),
        timed_probe(request, 1, 40),
    )

    # Documents current behavior only.
    # Maximum inter-probe gap is not yet enforced.
    assert_verified(
        verify(data, probes=probes)
    )


def test_expired_window_with_successes(verification_data):
    data = historical_data(verification_data, age=65)
    request = data["request"]

    probes = (
        timed_probe(request, 0, 50),
        timed_probe(request, 1, 55),
    )

    assert_unknown(
        verify(data, probes=probes)
    )


def test_expired_window_without_successes(verification_data):
    data = historical_data(verification_data, age=65)
    request = data["request"]

    probes = (
        timed_probe(
            request,
            0,
            50,
            application_health_confirmed=False,
        ),
        timed_probe(request, 1, 55),
    )

    result = verify(data, probes=probes)

    assert result.status is ExternalServiceVerificationStatus.FAILED
    assert result.verified is False
    assert_no_authority(result)


def test_probe_exceeds_verification_window(verification_data):
    data = historical_data(verification_data, age=70)
    request = data["request"]

    probes = (
        timed_probe(request, 0, 55),
        timed_probe(request, 1, 58).model_copy(
            update={
                "started_at": (
                    request.requested_at
                    + timedelta(seconds=61)
                ),
                "checked_at": (
                    request.requested_at
                    + timedelta(seconds=62)
                ),
            }
        ),
    )

    assert_unknown(
        verify(data, probes=probes)
    )


def test_probe_duration_exceeded(verification_data):
    data = historical_data(verification_data, age=45)
    request = data["request"]

    probe = make_probe(
        request,
        0,
        started_at=request.requested_at,
        checked_at=(
            request.requested_at + timedelta(seconds=31)
        ),
    )

    assert_unknown(
        verify(data, probes=(probe,))
    )


@pytest.mark.parametrize(
    "clock_values",
    [(100.0, 131.0), (100.0, 99.0)],
)
def test_invalid_assessment_clock(
    verification_data,
    monkeypatch,
    clock_values,
):
    readings = iter(clock_values)

    monkeypatch.setattr(
        verifier_module,
        "monotonic",
        lambda: next(readings),
    )

    assert_unknown(
        verify(verification_data)
    )


@pytest.mark.parametrize(
    "config",
    [None, {}, True, "invalid"],
)
def test_invalid_verifier_configuration(config):
    with pytest.raises(ValueError):
        ExternalServiceVerifier(config=config)


def test_invalid_request_type(verification_data):
    with pytest.raises(ValueError):
        verify(verification_data, request=None)


@pytest.mark.parametrize(
    "field,value",
    [
        ("probe_provider", "internal:probe"),
        ("service_verifier", "internal:verifier"),
        ("probe_provider", "service-verifier-test"),
        ("service_verifier", "service-safety-test"),
    ],
)
def test_invalid_provider_configuration(
    verification_data,
    field,
    value,
):
    with pytest.raises(ValueError):
        config = replace(
            verification_data["config"],
            **{field: value},
        )

        ExternalServiceVerifier(config=config)
