"""Synthetic Cloudflare DNS model validation tests."""

from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.models.cloudflare_dns import (
    DNSRecordType,
    DNSRecordSnapshot,
    CloudflareDNSRequest,
    CloudflareDNSExecutionStatus,
    CloudflareDNSExecutionResult,
    CloudflareDNSVerificationStatus,
    CloudflareDNSVerificationResult,
)


NOW = datetime(2026, 11, 25, tzinfo=timezone.utc)


def record_data(**changes):
    data = {
        "zone_id": "a" * 32,
        "record_id": "b" * 32,
        "name": "service.example.test",
        "record_type": DNSRecordType.A,
        "content": "192.0.2.10",
        "proxied": False,
        "ttl": 300,
    }

    data.update(changes)
    return data


def make_record(**changes):
    return DNSRecordSnapshot(**record_data(**changes))


def request_data(**changes):
    data = {
        "event_id": "event-001",
        "incident_id": "incident-001",
        "operation_id": "dns-001",
        "fencing_operation_id": "fencing-001",
        "promotion_operation_id": "promotion-001",
        "write_operation_id": "write-001",
        "zone_name": "example.test",
        "previous_record": make_record(),
        "desired_record": make_record(
            content="198.51.100.20"
        ),
        "requested_at": NOW,
    }

    data.update(changes)
    return data


def make_request(**changes):
    return CloudflareDNSRequest(
        **request_data(**changes)
    )


def execution_data(**changes):
    request = make_request()

    data = {
        "request": request,
        "status": CloudflareDNSExecutionStatus.UPDATED,
        "executor": "dns-executor-test",
        "completed_at": NOW + timedelta(seconds=1),
        "reason": "Synthetic API update evidence",
        "observed_record": request.desired_record,
        "api_success_confirmed": True,
        "update_confirmed": True,
        "evidence_reference": "synthetic:dns-update",
    }

    data.update(changes)
    return data


def verification_data(**changes):
    request = make_request()

    data = {
        "request": request,
        "status": CloudflareDNSVerificationStatus.VERIFIED,
        "verifier": "dns-verifier-test",
        "checked_at": NOW + timedelta(seconds=2),
        "reason": "Synthetic independent record observation",
        "observed_record": request.desired_record,
        "independent_query_confirmed": True,
        "record_identity_confirmed": True,
        "desired_record_confirmed": True,
        "evidence_reference": "synthetic:dns-readback",
    }

    data.update(changes)
    return data


@pytest.mark.parametrize(
    "record_type,content",
    [
        (DNSRecordType.A, "192.0.2.10"),
        (DNSRecordType.AAAA, "2001:db8::10"),
        (DNSRecordType.CNAME, "origin.example.test"),
    ],
)
def test_valid_record_types(record_type, content):
    record = make_record(
        record_type=record_type,
        content=content,
    )

    assert record.record_type is record_type
    assert record.content == content


@pytest.mark.parametrize(
    "field",
    ["zone_id", "record_id"],
)
@pytest.mark.parametrize(
    "value",
    [
        "",
        "a" * 31,
        "a" * 33,
        "A" * 32,
        "g" * 32,
        123,
        None,
    ],
)
def test_invalid_cloudflare_identifiers(field, value):
    with pytest.raises(ValidationError):
        make_record(**{field: value})


@pytest.mark.parametrize(
    "name",
    [
        "",
        "localhost",
        "Service.example.test",
        "service.example.test.",
        "service..example.test",
        "-service.example.test",
        "service-.example.test",
        "service_example.test",
        "https://example.test",
        "192.0.2.10",
        "a" * 64 + ".example.test",
        " service.example.test",
    ],
)
def test_invalid_record_names(name):
    with pytest.raises(ValidationError):
        make_record(name=name)


@pytest.mark.parametrize(
    "content",
    [
        "",
        "not-an-ip",
        "999.1.1.1",
        "192.000.2.10",
        "2001:db8::10",
        "0.0.0.0",
        "127.0.0.1",
        "169.254.1.1",
        "224.0.0.1",
        "192.0.2.10/24",
        " 192.0.2.10",
    ],
)
def test_invalid_ipv4_content(content):
    with pytest.raises(ValidationError):
        make_record(content=content)


@pytest.mark.parametrize(
    "content",
    [
        "192.0.2.10",
        "::",
        "::1",
        "ff02::1",
        "fe80::1",
        "fe80::1%eth0",
        "2001:0db8::10",
        "2001:db8::10/64",
        "invalid-ipv6",
    ],
)
def test_invalid_ipv6_content(content):
    with pytest.raises(ValidationError):
        make_record(
            record_type=DNSRecordType.AAAA,
            content=content,
        )


@pytest.mark.parametrize(
    "content",
    [
        "",
        "localhost",
        "192.0.2.10",
        "https://origin.example.test",
        "origin.example.test.",
        "Origin.example.test",
        "service.example.test",
        "origin..example.test",
    ],
)
def test_invalid_cname_content(content):
    with pytest.raises(ValidationError):
        make_record(
            record_type=DNSRecordType.CNAME,
            content=content,
        )


@pytest.mark.parametrize(
    "record_type",
    ["TXT", "MX", "NS", "SRV", "", None],
)
def test_unsupported_record_types(record_type):
    with pytest.raises(ValidationError):
        make_record(record_type=record_type)


@pytest.mark.parametrize(
    "value",
    [0, 1, "true", "false", None],
)
def test_proxy_requires_strict_boolean(value):
    with pytest.raises(ValidationError):
        make_record(proxied=value)


@pytest.mark.parametrize(
    "ttl",
    [0, -1, 86401, 2, 29, "300", 300.0, True, None],
)
def test_invalid_ttl(ttl):
    with pytest.raises(ValidationError):
        make_record(ttl=ttl)


@pytest.mark.parametrize(
    "ttl",
    [1, 30, 300, 86400],
)
def test_valid_unproxied_ttl(ttl):
    assert make_record(ttl=ttl).ttl == ttl


def test_proxied_record_requires_automatic_ttl():
    record = make_record(
        proxied=True,
        ttl=1,
    )

    assert record.proxied is True
    assert record.ttl == 1


@pytest.mark.parametrize("ttl", [30, 300, 86400])
def test_proxied_record_rejects_explicit_ttl(ttl):
    with pytest.raises(ValidationError):
        make_record(
            proxied=True,
            ttl=ttl,
        )


def test_valid_content_only_transition():
    request = make_request()

    assert (
        request.previous_record.content
        != request.desired_record.content
    )

    for field in (
        "zone_id",
        "record_id",
        "name",
        "record_type",
        "proxied",
        "ttl",
    ):
        assert (
            getattr(request.previous_record, field)
            == getattr(request.desired_record, field)
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"zone_id": "c" * 32},
        {"record_id": "d" * 32},
        {"name": "other.example.test"},
        {
            "record_type": DNSRecordType.AAAA,
            "content": "2001:db8::20",
        },
        {"proxied": True, "ttl": 1},
        {"ttl": 600},
    ],
)
def test_request_rejects_record_configuration_changes(
    changes,
):
    data = {
        "content": "198.51.100.20",
    }

    data.update(changes)

    with pytest.raises(ValidationError):
        make_request(
            desired_record=make_record(**data)
        )


def test_request_rejects_unchanged_destination():
    with pytest.raises(ValidationError):
        make_request(
            desired_record=make_record()
        )


@pytest.mark.parametrize(
    "zone_name",
    [
        "other.test",
        "ample.test",
        "Example.test",
        "example.test.",
        "",
    ],
)
def test_request_rejects_invalid_zone(zone_name):
    with pytest.raises(ValidationError):
        make_request(zone_name=zone_name)


def test_request_allows_zone_apex_record():
    request = make_request(
        previous_record=make_record(
            name="example.test"
        ),
        desired_record=make_record(
            name="example.test",
            content="198.51.100.20",
        ),
    )

    assert request.previous_record.name == request.zone_name


@pytest.mark.parametrize(
    "field",
    [
        "event_id",
        "incident_id",
        "operation_id",
        "fencing_operation_id",
        "promotion_operation_id",
        "write_operation_id",
    ],
)
@pytest.mark.parametrize(
    "value",
    ["", " ", "x" * 129, 123, None],
)
def test_request_rejects_invalid_identifiers(field, value):
    with pytest.raises(ValidationError):
        make_request(**{field: value})


@pytest.mark.parametrize(
    "first,second",
    [
        ("operation_id", "fencing_operation_id"),
        ("operation_id", "promotion_operation_id"),
        ("operation_id", "write_operation_id"),
        ("fencing_operation_id", "promotion_operation_id"),
        ("fencing_operation_id", "write_operation_id"),
        ("promotion_operation_id", "write_operation_id"),
    ],
)
def test_request_rejects_operation_id_reuse(first, second):
    data = request_data()
    data[first] = data[second]

    with pytest.raises(ValidationError):
        CloudflareDNSRequest(**data)


def test_request_rejects_naive_timestamp():
    with pytest.raises(ValidationError):
        make_request(
            requested_at=NOW.replace(tzinfo=None)
        )


def test_valid_updated_execution():
    result = CloudflareDNSExecutionResult(
        **execution_data()
    )

    assert result.status is CloudflareDNSExecutionStatus.UPDATED
    assert result.api_success_confirmed is True
    assert result.update_confirmed is True
    assert result.observed_record == result.request.desired_record


@pytest.mark.parametrize(
    "field,value",
    [
        ("api_success_confirmed", False),
        ("update_confirmed", False),
        ("api_success_confirmed", 1),
        ("update_confirmed", "true"),
        ("observed_record", None),
        ("evidence_reference", None),
        ("evidence_reference", ""),
        ("reason", ""),
        ("executor", ""),
        ("completed_at", NOW - timedelta(seconds=1)),
        ("completed_at", NOW.replace(tzinfo=None)),
    ],
)
def test_updated_execution_requires_complete_evidence(
    field,
    value,
):
    with pytest.raises(ValidationError):
        CloudflareDNSExecutionResult(
            **execution_data(**{field: value})
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"content": "192.0.2.10"},
        {"content": "203.0.113.30"},
        {"record_id": "c" * 32},
        {"zone_id": "d" * 32},
        {"name": "other.example.test"},
        {"ttl": 600},
        {"proxied": True, "ttl": 1},
    ],
)
def test_updated_execution_rejects_wrong_record(changes):
    data = {"content": "198.51.100.20"}
    data.update(changes)

    with pytest.raises(ValidationError):
        CloudflareDNSExecutionResult(
            **execution_data(
                observed_record=make_record(**data)
            )
        )


@pytest.mark.parametrize(
    "status",
    [
        CloudflareDNSExecutionStatus.FAILED,
        CloudflareDNSExecutionStatus.UNKNOWN,
    ],
)
def test_nonupdated_execution_cannot_claim_update(status):
    with pytest.raises(ValidationError):
        CloudflareDNSExecutionResult(
            **execution_data(status=status)
        )


@pytest.mark.parametrize(
    "status",
    [
        CloudflareDNSExecutionStatus.FAILED,
        CloudflareDNSExecutionStatus.UNKNOWN,
    ],
)
def test_valid_nonupdated_execution(status):
    result = CloudflareDNSExecutionResult(
        **execution_data(
            status=status,
            observed_record=None,
            api_success_confirmed=False,
            update_confirmed=False,
            evidence_reference=None,
        )
    )

    assert result.status is status
    assert result.update_confirmed is False


def test_valid_verified_observation():
    result = CloudflareDNSVerificationResult(
        **verification_data()
    )

    assert (
        result.status
        is CloudflareDNSVerificationStatus.VERIFIED
    )

    assert result.independent_query_confirmed is True
    assert result.record_identity_confirmed is True
    assert result.desired_record_confirmed is True
    assert result.observed_record == result.request.desired_record


@pytest.mark.parametrize(
    "field,value",
    [
        ("independent_query_confirmed", False),
        ("record_identity_confirmed", False),
        ("desired_record_confirmed", False),
        ("independent_query_confirmed", 1),
        ("record_identity_confirmed", "true"),
        ("desired_record_confirmed", None),
        ("observed_record", None),
        ("evidence_reference", None),
        ("evidence_reference", ""),
        ("reason", ""),
        ("verifier", ""),
        ("checked_at", NOW - timedelta(seconds=1)),
        ("checked_at", NOW.replace(tzinfo=None)),
    ],
)
def test_verified_observation_requires_complete_evidence(
    field,
    value,
):
    with pytest.raises(ValidationError):
        CloudflareDNSVerificationResult(
            **verification_data(**{field: value})
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"content": "192.0.2.10"},
        {"content": "203.0.113.30"},
        {"record_id": "c" * 32},
        {"zone_id": "d" * 32},
        {"name": "other.example.test"},
        {"ttl": 600},
        {"proxied": True, "ttl": 1},
    ],
)
def test_verified_observation_rejects_wrong_record(changes):
    data = {"content": "198.51.100.20"}
    data.update(changes)

    with pytest.raises(ValidationError):
        CloudflareDNSVerificationResult(
            **verification_data(
                observed_record=make_record(**data)
            )
        )


@pytest.mark.parametrize(
    "status",
    [
        CloudflareDNSVerificationStatus.NOT_VERIFIED,
        CloudflareDNSVerificationStatus.UNKNOWN,
    ],
)
def test_nonverified_observation_cannot_claim_all_checks(
    status,
):
    with pytest.raises(ValidationError):
        CloudflareDNSVerificationResult(
            **verification_data(status=status)
        )


@pytest.mark.parametrize(
    "status",
    [
        CloudflareDNSVerificationStatus.NOT_VERIFIED,
        CloudflareDNSVerificationStatus.UNKNOWN,
    ],
)
def test_valid_nonverified_observation(status):
    result = CloudflareDNSVerificationResult(
        **verification_data(
            status=status,
            observed_record=None,
            independent_query_confirmed=False,
            record_identity_confirmed=False,
            desired_record_confirmed=False,
            evidence_reference=None,
        )
    )

    assert result.status is status
    assert result.desired_record_confirmed is False


def test_identity_confirmation_requires_record():
    with pytest.raises(ValidationError):
        CloudflareDNSVerificationResult(
            **verification_data(
                status=CloudflareDNSVerificationStatus.UNKNOWN,
                observed_record=None,
                desired_record_confirmed=False,
            )
        )


def test_identity_confirmation_rejects_wrong_record_id():
    with pytest.raises(ValidationError):
        CloudflareDNSVerificationResult(
            **verification_data(
                status=CloudflareDNSVerificationStatus.NOT_VERIFIED,
                observed_record=make_record(
                    record_id="c" * 32
                ),
                desired_record_confirmed=False,
            )
        )


def test_desired_confirmation_rejects_previous_record():
    with pytest.raises(ValidationError):
        CloudflareDNSVerificationResult(
            **verification_data(
                status=CloudflareDNSVerificationStatus.NOT_VERIFIED,
                observed_record=make_record(),
                independent_query_confirmed=False,
            )
        )


@pytest.mark.parametrize(
    "model,data_factory",
    [
        (DNSRecordSnapshot, record_data),
        (CloudflareDNSRequest, request_data),
        (CloudflareDNSExecutionResult, execution_data),
        (CloudflareDNSVerificationResult, verification_data),
    ],
)
def test_models_reject_extra_fields(model, data_factory):
    data = data_factory()
    data["unexpected_field"] = "unexpected"

    with pytest.raises(ValidationError):
        model(**data)


@pytest.mark.parametrize(
    "model,data_factory,field,value",
    [
        (
            DNSRecordSnapshot,
            record_data,
            "content",
            "203.0.113.30",
        ),
        (
            CloudflareDNSRequest,
            request_data,
            "event_id",
            "other-event",
        ),
        (
            CloudflareDNSExecutionResult,
            execution_data,
            "update_confirmed",
            False,
        ),
        (
            CloudflareDNSVerificationResult,
            verification_data,
            "desired_record_confirmed",
            False,
        ),
    ],
)
def test_models_are_frozen(
    model,
    data_factory,
    field,
    value,
):
    instance = model(**data_factory())

    with pytest.raises(ValidationError):
        setattr(instance, field, value)


@pytest.mark.parametrize(
    "model,data_factory",
    [
        (DNSRecordSnapshot, record_data),
        (CloudflareDNSRequest, request_data),
        (CloudflareDNSExecutionResult, execution_data),
        (CloudflareDNSVerificationResult, verification_data),
    ],
)
def test_model_serialization_roundtrip(model, data_factory):
    instance = model(**data_factory())

    restored = model.model_validate_json(
        instance.model_dump_json()
    )

    assert restored == instance


def test_durable_roundtrip_cloudflarednsrequest(tmp_path):
    from datetime import timedelta
    from uuid import uuid4

    from test_durable_request_roundtrip import (
        assert_durable_roundtrip,
    )

    from app.services.recovery_execution_journal import (
        build_journal_operation,
    )

    request = make_request()

    assert type(request).__name__ == "CloudflareDNSRequest"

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
