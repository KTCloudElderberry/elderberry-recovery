"""Synthetic Cloudflare DNS executor tests."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.models.cloudflare_dns import (
    DNSRecordSnapshot,
    CloudflareDNSExecutionStatus,
    CloudflareDNSExecutionResult,
)
from app.services.cloudflare_dns_safety import (
    CloudflareDNSSafetyResult,
    CloudflareDNSSafetyStatus,
)
from app.services.cloudflare_dns_executor import (
    CloudflareDNSExecutor,
    validate_cloudflare_dns_execution_result,
)

# Pytest's default prepend import mode exposes sibling
# test modules. Only synthetic fixtures are imported.
from test_cloudflare_dns_safety import scenario


EXECUTOR_ID = "dns-executor-test"


class RecordingBackend:

    def __init__(self):
        self.calls = []

    def submit(self, request):
        self.calls.append(request)
        raise AssertionError(
            "DNS backend must not be called"
        )


@pytest.fixture
def backend():
    return RecordingBackend()


@pytest.fixture
def safety(scenario):
    return CloudflareDNSSafetyResult(
        status=CloudflareDNSSafetyStatus.PASSED,
        request=scenario["request"],
        checked_at=datetime.now(timezone.utc),
        reason="Synthetic safety metadata",
    )


@pytest.fixture
def updated(scenario):
    request = scenario["request"]

    return CloudflareDNSExecutionResult(
        request=request,
        status=CloudflareDNSExecutionStatus.UPDATED,
        executor=EXECUTOR_ID,
        completed_at=datetime.now(timezone.utc),
        reason="Synthetic DNS update",
        observed_record=request.desired_record,
        api_success_confirmed=True,
        update_confirmed=True,
        evidence_reference="synthetic:dns-update",
    )


def make_executor(scenario, backend=None):
    return CloudflareDNSExecutor(
        config=scenario["config"],
        executor_id=EXECUTOR_ID,
        backend=backend,
    )


def execute(
    scenario,
    safety,
    backend=None,
    request=None,
):
    executor = make_executor(scenario, backend)

    return executor.execute(
        request=(
            scenario["request"]
            if request is None
            else request
        ),
        safety=safety,
    )


def validate(scenario, result, **changes):
    arguments = {
        "request": scenario["request"],
        "result": result,
        "expected_executor": EXECUTOR_ID,
    }

    arguments.update(changes)

    return validate_cloudflare_dns_execution_result(
        **arguments
    )


def assert_failed(result):
    assert result.status is CloudflareDNSExecutionStatus.FAILED
    assert result.api_success_confirmed is False
    assert result.update_confirmed is False
    assert result.observed_record is None
    assert result.evidence_reference is None
    assert result.reason


def assert_unknown(result):
    assert result.status is CloudflareDNSExecutionStatus.UNKNOWN
    assert result.api_success_confirmed is False
    assert result.update_confirmed is False
    assert result.observed_record is None
    assert result.evidence_reference is None
    assert result.reason


def test_valid_safety_does_not_authorize_backend(
    scenario,
    safety,
    backend,
):
    result = execute(
        scenario,
        safety,
        backend,
    )

    assert_failed(result)
    assert backend.calls == []
    assert result.request == scenario["request"]


def test_missing_backend_fails_closed(
    scenario,
    safety,
):
    assert_failed(
        execute(scenario, safety)
    )


@pytest.mark.parametrize(
    "invalid_safety",
    [None, {}, object()],
)
def test_missing_or_invalid_safety_blocks(
    scenario,
    backend,
    invalid_safety,
):
    assert_failed(
        execute(
            scenario,
            invalid_safety,
            backend,
        )
    )

    assert backend.calls == []


@pytest.mark.parametrize(
    "status",
    [
        CloudflareDNSSafetyStatus.BLOCKED,
        "PASSED",
        None,
        True,
    ],
)
def test_exact_passed_status_required(
    scenario,
    safety,
    backend,
    status,
):
    result = execute(
        scenario,
        replace(safety, status=status),
        backend,
    )

    assert_failed(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "field,value",
    [
        ("request", None),
        ("request", {}),
        ("reason", ""),
        ("reason", " "),
        ("reason", "x" * 1025),
        ("reason", None),
        ("checked_at", None),
    ],
)
def test_invalid_safety_metadata_blocks(
    scenario,
    safety,
    backend,
    field,
    value,
):
    result = execute(
        scenario,
        replace(safety, **{field: value}),
        backend,
    )

    assert_failed(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "other-event"),
        ("incident_id", "other-incident"),
        ("operation_id", "other-dns"),
        ("fencing_operation_id", "other-fencing"),
        ("promotion_operation_id", "other-promotion"),
        ("write_operation_id", "other-write"),
    ],
)
def test_safety_request_mismatch_blocks(
    scenario,
    safety,
    backend,
    field,
    value,
):
    other = scenario["request"].model_copy(
        update={field: value}
    )

    result = execute(
        scenario,
        replace(safety, request=other),
        backend,
    )

    assert_failed(result)
    assert backend.calls == []


@pytest.mark.parametrize("offset", [-60, -5, 60])
def test_invalid_safety_timestamp_blocks(
    scenario,
    safety,
    backend,
    offset,
):
    checked_at = (
        scenario["request"].requested_at
        + timedelta(seconds=offset)
    )

    result = execute(
        scenario,
        replace(safety, checked_at=checked_at),
        backend,
    )

    assert_failed(result)
    assert backend.calls == []


def test_naive_safety_timestamp_blocks(
    scenario,
    safety,
    backend,
):
    result = execute(
        scenario,
        replace(
            safety,
            checked_at=datetime.now(),
        ),
        backend,
    )

    assert_failed(result)
    assert backend.calls == []


def test_stale_request_blocks(
    scenario,
    safety,
    backend,
):
    request = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    result = execute(
        scenario,
        replace(safety, request=request),
        backend,
        request=request,
    )

    assert_failed(result)
    assert backend.calls == []


def test_future_request_rejected(
    scenario,
    safety,
    backend,
):
    request = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    with pytest.raises(ValueError):
        execute(
            scenario,
            safety,
            backend,
            request=request,
        )

    assert backend.calls == []


@pytest.mark.parametrize(
    "invalid_request",
    [{}, object(), "invalid"],
)
def test_invalid_request_type_rejected(
    scenario,
    safety,
    backend,
    invalid_request,
):
    with pytest.raises(ValueError):
        execute(
            scenario,
            safety,
            backend,
            request=invalid_request,
        )

    assert backend.calls == []


def test_naive_request_timestamp_rejected(
    scenario,
    safety,
    backend,
):
    request = scenario["request"].model_copy(
        update={"requested_at": datetime.now()}
    )

    with pytest.raises(ValueError):
        execute(
            scenario,
            safety,
            backend,
            request=request,
        )

    assert backend.calls == []


@pytest.mark.parametrize(
    "changes",
    [
        {"content": "203.0.113.30"},
        {"ttl": 600},
        {"proxied": True, "ttl": 1},
    ],
)
def test_unconfigured_record_change_blocks(
    scenario,
    safety,
    backend,
    changes,
):
    original = scenario["request"]

    previous = original.previous_record
    desired = original.desired_record

    if "content" not in changes:
        previous = DNSRecordSnapshot(
            **{
                **previous.model_dump(),
                **changes,
            }
        )

    desired = DNSRecordSnapshot(
        **{
            **desired.model_dump(),
            **changes,
        }
    )

    request = original.model_copy(
        update={
            "previous_record": previous,
            "desired_record": desired,
        }
    )

    result = execute(
        scenario,
        replace(safety, request=request),
        backend,
        request=request,
    )

    assert_failed(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "changes",
    [
        {"zone_id": "c" * 32},
        {"record_id": "d" * 32},
        {"name": "other.example.test"},
    ],
)
def test_unconfigured_record_identity_blocks(
    scenario,
    safety,
    backend,
    changes,
):
    original = scenario["request"]

    previous = DNSRecordSnapshot(
        **{
            **original.previous_record.model_dump(),
            **changes,
        }
    )

    desired = DNSRecordSnapshot(
        **{
            **original.desired_record.model_dump(),
            **changes,
        }
    )

    request = original.model_copy(
        update={
            "previous_record": previous,
            "desired_record": desired,
        }
    )

    result = execute(
        scenario,
        replace(safety, request=request),
        backend,
        request=request,
    )

    assert_failed(result)
    assert backend.calls == []


@pytest.mark.parametrize(
    "executor_id",
    [
        "",
        " ",
        None,
        123,
        "x" * 129,
        "internal:forged",
        "internal:cloudflare-dns-validation",
        "dns-provider-test",
        "write-executor-test",
        "write-verifier-test",
    ],
)
def test_invalid_executor_identity_rejected(
    scenario,
    backend,
    executor_id,
):
    with pytest.raises(ValueError):
        CloudflareDNSExecutor(
            config=scenario["config"],
            executor_id=executor_id,
            backend=backend,
        )

    assert backend.calls == []


def test_invalid_configuration_rejected(backend):
    with pytest.raises(ValueError):
        CloudflareDNSExecutor(
            config=None,
            executor_id=EXECUTOR_ID,
            backend=backend,
        )

    assert backend.calls == []


def test_valid_updated_metadata_is_preserved(
    scenario,
    updated,
):
    result = validate(scenario, updated)

    assert result == updated
    assert result.status is CloudflareDNSExecutionStatus.UPDATED


@pytest.mark.parametrize(
    "result",
    [None, {}, object(), "UPDATED"],
)
def test_invalid_execution_result_type_is_unknown(
    scenario,
    result,
):
    assert_unknown(
        validate(scenario, result)
    )


@pytest.mark.parametrize(
    "expected_executor",
    [
        "",
        " ",
        None,
        123,
        "internal:forged",
        "other-executor",
    ],
)
def test_invalid_expected_executor_is_unknown(
    scenario,
    updated,
    expected_executor,
):
    assert_unknown(
        validate(
            scenario,
            updated,
            expected_executor=expected_executor,
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("executor", "other-executor"),
        ("executor", ""),
        ("executor", 123),
        ("status", "UPDATED"),
        ("status", None),
        ("api_success_confirmed", False),
        ("api_success_confirmed", 1),
        ("api_success_confirmed", "true"),
        ("update_confirmed", False),
        ("update_confirmed", 1),
        ("update_confirmed", "true"),
        ("evidence_reference", None),
        ("evidence_reference", ""),
        ("evidence_reference", " "),
        ("evidence_reference", "x" * 513),
        ("observed_record", None),
        ("observed_record", {}),
        ("request", None),
        ("request", {}),
    ],
)
def test_invalid_updated_metadata_is_unknown(
    scenario,
    updated,
    field,
    value,
):
    forged = updated.model_copy(
        update={field: value}
    )

    assert_unknown(
        validate(scenario, forged)
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "other-event"),
        ("incident_id", "other-incident"),
        ("operation_id", "other-dns"),
        ("fencing_operation_id", "other-fencing"),
        ("promotion_operation_id", "other-promotion"),
        ("write_operation_id", "other-write"),
    ],
)
def test_execution_request_mismatch_is_unknown(
    scenario,
    updated,
    field,
    value,
):
    other = updated.request.model_copy(
        update={field: value}
    )

    forged = updated.model_copy(
        update={"request": other}
    )

    assert_unknown(
        validate(scenario, forged)
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"content": "192.0.2.10"},
        {"content": "203.0.113.30"},
        {"zone_id": "c" * 32},
        {"record_id": "d" * 32},
        {"name": "other.example.test"},
        {"ttl": 600},
        {"proxied": True, "ttl": 1},
    ],
)
def test_observed_record_mismatch_is_unknown(
    scenario,
    updated,
    changes,
):
    record = DNSRecordSnapshot(
        **{
            **updated.observed_record.model_dump(),
            **changes,
        }
    )

    forged = updated.model_copy(
        update={"observed_record": record}
    )

    assert_unknown(
        validate(scenario, forged)
    )


def test_forged_record_proxy_type_is_unknown(
    scenario,
    updated,
):
    record = updated.observed_record.model_copy(
        update={"proxied": 0}
    )

    forged = updated.model_copy(
        update={"observed_record": record}
    )

    assert_unknown(
        validate(scenario, forged)
    )


@pytest.mark.parametrize(
    "offset",
    [-60, -5, 60],
)
def test_invalid_completion_timestamp_is_unknown(
    scenario,
    updated,
    offset,
):
    forged = updated.model_copy(
        update={
            "completed_at": (
                updated.request.requested_at
                + timedelta(seconds=offset)
            )
        }
    )

    assert_unknown(
        validate(scenario, forged)
    )


def test_naive_completion_timestamp_is_unknown(
    scenario,
    updated,
):
    forged = updated.model_copy(
        update={"completed_at": datetime.now()}
    )

    assert_unknown(
        validate(scenario, forged)
    )


@pytest.mark.parametrize(
    "status",
    [
        CloudflareDNSExecutionStatus.FAILED,
        CloudflareDNSExecutionStatus.UNKNOWN,
    ],
)
def test_nonupdated_result_cannot_claim_update(
    scenario,
    updated,
    status,
):
    forged = updated.model_copy(
        update={"status": status}
    )

    assert_unknown(
        validate(scenario, forged)
    )


@pytest.mark.parametrize(
    "status",
    [
        CloudflareDNSExecutionStatus.FAILED,
        CloudflareDNSExecutionStatus.UNKNOWN,
    ],
)
def test_valid_nonupdated_metadata_preserved(
    scenario,
    status,
):
    result = CloudflareDNSExecutionResult(
        request=scenario["request"],
        status=status,
        executor=EXECUTOR_ID,
        completed_at=datetime.now(timezone.utc),
        reason="Synthetic nonupdated result",
    )

    assert validate(scenario, result) == result


def test_stale_validation_request_is_unknown(
    scenario,
    updated,
):
    request = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    result = updated.model_copy(
        update={"request": request}
    )

    assert_unknown(
        validate(
            scenario,
            result,
            request=request,
        )
    )


def test_future_validation_request_rejected(
    scenario,
    updated,
):
    request = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    with pytest.raises(ValueError):
        validate(
            scenario,
            updated,
            request=request,
        )


def test_repeated_execution_remains_blocked(
    scenario,
    safety,
    backend,
):
    executor = make_executor(
        scenario,
        backend,
    )

    for _ in range(3):
        result = executor.execute(
            request=scenario["request"],
            safety=safety,
        )

        assert_failed(result)

    assert backend.calls == []
