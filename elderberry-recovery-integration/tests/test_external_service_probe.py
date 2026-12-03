"""Synthetic external service probe tests.

No real DNS, HTTP, TLS, or infrastructure requests.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.models.external_service_verification import (
    ExternalServiceProbeResult,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyResult,
    ExternalServiceSafetyStatus,
)
from app.services.external_service_probe import (
    ExternalServiceProbe,
    validate_external_service_probe_result,
)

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


class RecordingBackend:
    def __init__(self):
        self.calls = []

    def probe(self, *, request, probe_id):
        self.calls.append((request, probe_id))

        raise AssertionError(
            "Probe backend must not be invoked"
        )


@pytest.fixture
def backend():
    return RecordingBackend()


@pytest.fixture
def probe_request(service_scenario):
    return service_scenario["request"]


@pytest.fixture
def safety(probe_request):
    return ExternalServiceSafetyResult(
        status=ExternalServiceSafetyStatus.PASSED,
        request=probe_request,
        checked_at=datetime.now(timezone.utc),
        reason="Synthetic service safety metadata",
    )


@pytest.fixture
def valid_observation(service_request):
    return make_probe(service_request, 0)


def assert_unsuccessful(result):
    assert isinstance(
        result,
        ExternalServiceProbeResult,
    )

    assert result.successful is False


def execute(data, backend, safety, **changes):
    probe = ExternalServiceProbe(
        config=data["config"],
        backend=backend,
    )

    values = {
        "request": data["request"],
        "probe_id": "probe-001",
        "safety": safety,
    }

    values.update(changes)

    return probe.execute(**values)


def validate(request, result, **changes):
    values = {
        "request": request,
        "probe_id": "probe-0",
        "result": result,
        "expected_provider": "service-probe-test",
    }

    values.update(changes)

    return validate_external_service_probe_result(
        **values
    )


def assert_not_successful(result):
    if result is None:
        return

    assert isinstance(
        result,
        ExternalServiceProbeResult,
    )

    assert result.successful is False


def test_backend_is_never_called(
    service_scenario,
    backend,
    safety,
):
    result = execute(
        service_scenario,
        backend,
        safety,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


def test_missing_backend(
    service_scenario,
    safety,
):
    result = execute(
        service_scenario,
        None,
        safety,
    )

    assert_unsuccessful(result)


def test_missing_safety(
    service_scenario,
    backend,
):
    result = execute(
        service_scenario,
        backend,
        None,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "invalid_safety",
    [{}, True, "PASSED", 1],
)
def test_invalid_safety_type(
    service_scenario,
    backend,
    invalid_safety,
):
    result = execute(
        service_scenario,
        backend,
        invalid_safety,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


def test_blocked_safety(
    service_scenario,
    backend,
    safety,
):
    blocked = replace(
        safety,
        status=ExternalServiceSafetyStatus.BLOCKED,
    )

    result = execute(
        service_scenario,
        backend,
        blocked,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


def test_raw_string_safety_status(
    service_scenario,
    backend,
    safety,
):
    invalid = replace(
        safety,
        status="PASSED",
    )

    result = execute(
        service_scenario,
        backend,
        invalid,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "event-other"),
        ("incident_id", "incident-other"),
        ("operation_id", "service-other"),
        ("dns_operation_id", "dns-other"),
    ],
)
def test_safety_request_mismatch(
    service_scenario,
    backend,
    safety,
    field,
    value,
):
    other = safety.request.model_copy(
        update={field: value}
    )

    invalid = replace(
        safety,
        request=other,
    )

    result = execute(
        service_scenario,
        backend,
        invalid,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "offset",
    [-31, -1, 10],
)
def test_invalid_safety_timestamp(
    service_scenario,
    backend,
    safety,
    offset,
):
    invalid = replace(
        safety,
        checked_at=(
            datetime.now(timezone.utc)
            + timedelta(seconds=offset)
        ),
    )

    result = execute(
        service_scenario,
        backend,
        invalid,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


def test_naive_safety_timestamp(
    service_scenario,
    backend,
    safety,
):
    invalid = replace(
        safety,
        checked_at=datetime.now(),
    )

    result = execute(
        service_scenario,
        backend,
        invalid,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "reason",
    ["", None, " ", "x" * 1025],
)
def test_invalid_safety_reason(
    service_scenario,
    backend,
    safety,
    reason,
):
    invalid = replace(
        safety,
        reason=reason,
    )

    result = execute(
        service_scenario,
        backend,
        invalid,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "field,value",
    [
        ("required_consecutive_successes", 3),
        ("minimum_probe_interval_seconds", 3),
        ("verification_window_seconds", 90),
    ],
)
def test_probe_configuration_mismatch(
    service_scenario,
    backend,
    safety,
    field,
    value,
):
    request = (
        service_scenario["request"]
        .model_copy(update={field: value})
    )

    result = execute(
        service_scenario,
        backend,
        safety,
        request=request,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


def test_target_mismatch(
    service_scenario,
    backend,
    safety,
):
    request = service_scenario["request"]

    target = request.target.model_copy(
        update={
            "hostname": "other.example.test"
        }
    )

    request = request.model_copy(
        update={"target": target}
    )

    result = execute(
        service_scenario,
        backend,
        safety,
        request=request,
    )

    assert_unsuccessful(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "probe_id",
    ["", " ", None, 1, "x" * 129, "bad\nprobe", "bad\rprobe", "bad\tprobe", "bad\x00probe", "bad\x7fprobe"],
)
def test_invalid_probe_identifier(
    service_scenario,
    backend,
    safety,
    probe_id,
):
    with pytest.raises(ValueError):
        execute(
            service_scenario,
            backend,
            safety,
            probe_id=probe_id,
        )

    assert backend.calls == []


def test_expired_probe_window(
    service_scenario,
    backend,
    safety,
):
    request = (
        service_scenario["request"]
        .model_copy(
            update={
                "requested_at": (
                    datetime.now(timezone.utc)
                    - timedelta(seconds=61)
                )
            }
        )
    )

    with pytest.raises(ValueError):
        execute(
            service_scenario,
            backend,
            safety,
            request=request,
        )

    assert backend.calls == []


def test_valid_probe_observation(
    service_request,
    valid_observation,
):
    result = validate(
        service_request,
        valid_observation,
    )

    assert isinstance(
        result,
        ExternalServiceProbeResult,
    )

    assert result.successful is True
    assert result.request == service_request
    assert result.probe_id == "probe-0"
    assert result.provider == "service-probe-test"


@pytest.mark.parametrize("flag", FLAGS)
def test_incomplete_probe_is_not_successful(
    service_request,
    flag,
):
    observation = make_probe(
        service_request,
        **{flag: False},
    )

    result = validate(
        service_request,
        observation,
    )

    assert_not_successful(result)


@pytest.mark.parametrize("flag", FLAGS)
@pytest.mark.parametrize("value", [1, "true", None])
def test_forged_probe_flags(
    service_request,
    valid_observation,
    flag,
    value,
):
    forged = valid_observation.model_copy(
        update={flag: value}
    )

    result = validate(
        service_request,
        forged,
    )

    assert_not_successful(result)


@pytest.mark.parametrize(
    "field,value",
    [
        ("probe_id", "probe-other"),
        ("provider", "provider-other"),
        ("provider", ""),
        ("http_status", 500),
        ("http_status", "200"),
        ("http_status", True),
        ("observed_origin_id", "aws-origin-test"),
        ("observed_recovery_site_id", "aws-test"),
        ("observed_origin_id", None),
        ("observed_recovery_site_id", None),
        ("evidence_reference", None),
        ("evidence_reference", ""),
    ],
)
def test_forged_probe_observation(
    service_request,
    valid_observation,
    field,
    value,
):
    forged = valid_observation.model_copy(
        update={field: value}
    )

    result = validate(
        service_request,
        forged,
    )

    assert_not_successful(result)


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "event-other"),
        ("incident_id", "incident-other"),
        ("operation_id", "service-other"),
        ("dns_operation_id", "dns-other"),
    ],
)
def test_observation_request_mismatch(
    service_request,
    valid_observation,
    field,
    value,
):
    other = service_request.model_copy(
        update={field: value}
    )

    forged = valid_observation.model_copy(
        update={"request": other}
    )

    result = validate(
        service_request,
        forged,
    )

    assert_not_successful(result)


@pytest.mark.parametrize(
    "field,offset",
    [
        ("started_at", -1),
        ("checked_at", -1),
        ("started_at", 61),
        ("checked_at", 61),
        ("checked_at", 25),
    ],
)
def test_invalid_observation_timestamps(
    service_request,
    valid_observation,
    field,
    offset,
):
    forged = valid_observation.model_copy(
        update={
            field: (
                service_request.requested_at
                + timedelta(seconds=offset)
            )
        }
    )

    result = validate(
        service_request,
        forged,
    )

    assert_not_successful(result)


@pytest.mark.parametrize(
    "field",
    ["started_at", "checked_at"],
)
def test_naive_observation_timestamp(
    service_request,
    valid_observation,
    field,
):
    forged = valid_observation.model_copy(
        update={
            field: getattr(
                valid_observation,
                field,
            ).replace(tzinfo=None)
        }
    )

    result = validate(
        service_request,
        forged,
    )

    assert_not_successful(result)


def test_missing_observation(service_request):
    result = validate(
        service_request,
        None,
    )

    assert_not_successful(result)


@pytest.mark.parametrize(
    "invalid",
    [{}, True, "VERIFIED", 1],
)
def test_invalid_observation_type(
    service_request,
    invalid,
):
    result = validate(
        service_request,
        invalid,
    )

    assert_not_successful(result)


def test_unexpected_provider(
    service_request,
    valid_observation,
):
    result = validate(
        service_request,
        valid_observation,
        expected_provider="unexpected-provider",
    )

    assert_not_successful(result)


def test_unexpected_probe_identifier(
    service_request,
    valid_observation,
):
    result = validate(
        service_request,
        valid_observation,
        probe_id="probe-other",
    )

    assert_not_successful(result)


def test_blocked_result_cannot_be_trusted(
    service_scenario,
    backend,
    safety,
):
    result = execute(
        service_scenario,
        backend,
        safety,
    )

    validated = validate(
        service_scenario["request"],
        result,
        probe_id="probe-001",
    )

    assert_not_successful(validated)
    assert backend.calls == []
