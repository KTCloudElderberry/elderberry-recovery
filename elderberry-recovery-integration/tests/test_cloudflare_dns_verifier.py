"""Synthetic independent DNS verification tests."""

from datetime import datetime, timedelta, timezone

import pytest

from app.models.cloudflare_dns import (
    DNSRecordSnapshot,
    CloudflareDNSExecutionStatus,
    CloudflareDNSExecutionResult,
    CloudflareDNSVerificationStatus,
    CloudflareDNSVerificationResult,
)
from app.services.cloudflare_dns_verifier import (
    CloudflareDNSVerifier,
)

from test_cloudflare_dns_safety import scenario
from test_cloudflare_dns_executor import (
    EXECUTOR_ID,
    updated,
)


VERIFIER_ID = "dns-verifier-test"


@pytest.fixture
def observation(scenario, updated):
    return CloudflareDNSVerificationResult(
        request=scenario["request"],
        status=CloudflareDNSVerificationStatus.VERIFIED,
        verifier=VERIFIER_ID,
        checked_at=datetime.now(timezone.utc),
        reason="Synthetic independent DNS readback",
        observed_record=scenario["request"].desired_record,
        independent_query_confirmed=True,
        record_identity_confirmed=True,
        desired_record_confirmed=True,
        evidence_reference="synthetic:dns-independent-readback",
    )


def make_verifier(scenario, **changes):
    arguments = {
        "config": scenario["config"],
        "expected_executor": EXECUTOR_ID,
        "expected_verifier": VERIFIER_ID,
    }

    arguments.update(changes)

    return CloudflareDNSVerifier(**arguments)


def verify(scenario, updated, observation, **changes):
    arguments = {
        "request": scenario["request"],
        "execution": updated,
        "observation": observation,
    }

    arguments.update(changes)

    return make_verifier(scenario).verify(**arguments)


def assert_unknown(result):
    assert result.status is CloudflareDNSVerificationStatus.UNKNOWN
    assert result.independent_query_confirmed is False
    assert result.record_identity_confirmed is False
    assert result.desired_record_confirmed is False
    assert result.observed_record is None
    assert result.evidence_reference is None
    assert result.reason


def test_valid_independent_observation_preserved(
    scenario,
    updated,
    observation,
):
    result = verify(
        scenario,
        updated,
        observation,
    )

    assert result == observation
    assert result.status is CloudflareDNSVerificationStatus.VERIFIED


def test_negative_independent_observation(
    scenario,
    updated,
    observation,
):
    negative = CloudflareDNSVerificationResult(
        request=scenario["request"],
        status=CloudflareDNSVerificationStatus.NOT_VERIFIED,
        verifier=VERIFIER_ID,
        checked_at=datetime.now(timezone.utc),
        reason="Previous destination still observed",
        observed_record=scenario["request"].previous_record,
        independent_query_confirmed=True,
        record_identity_confirmed=True,
        desired_record_confirmed=False,
        evidence_reference="synthetic:negative-readback",
    )

    result = verify(
        scenario,
        updated,
        negative,
    )

    assert result == negative
    assert result.status is CloudflareDNSVerificationStatus.NOT_VERIFIED


@pytest.mark.parametrize(
    "invalid_observation",
    [None, {}, object(), "VERIFIED"],
)
def test_missing_or_invalid_observation(
    scenario,
    updated,
    invalid_observation,
):
    assert_unknown(
        verify(
            scenario,
            updated,
            invalid_observation,
        )
    )


@pytest.mark.parametrize(
    "invalid_execution",
    [None, {}, object(), "UPDATED"],
)
def test_missing_or_invalid_execution(
    scenario,
    observation,
    invalid_execution,
):
    assert_unknown(
        verify(
            scenario,
            invalid_execution,
            observation,
        )
    )


@pytest.mark.parametrize(
    "status",
    [
        CloudflareDNSExecutionStatus.FAILED,
        CloudflareDNSExecutionStatus.UNKNOWN,
    ],
)
def test_nonupdated_execution_blocks_verification(
    scenario,
    observation,
    status,
):
    execution = CloudflareDNSExecutionResult(
        request=scenario["request"],
        status=status,
        executor=EXECUTOR_ID,
        completed_at=datetime.now(timezone.utc),
        reason="Synthetic nonupdated execution",
    )

    assert_unknown(
        verify(
            scenario,
            execution,
            observation,
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("executor", "other-executor"),
        ("status", "UPDATED"),
        ("api_success_confirmed", False),
        ("update_confirmed", False),
        ("observed_record", None),
        ("evidence_reference", None),
    ],
)
def test_invalid_execution_metadata_blocks(
    scenario,
    updated,
    observation,
    field,
    value,
):
    forged = updated.model_copy(
        update={field: value}
    )

    assert_unknown(
        verify(
            scenario,
            forged,
            observation,
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("verifier", EXECUTOR_ID),
        ("verifier", "other-verifier"),
        ("verifier", ""),
        ("verifier", 123),
        ("status", "VERIFIED"),
        ("status", None),
        ("request", None),
        ("request", {}),
        ("observed_record", None),
        ("observed_record", {}),
        ("evidence_reference", None),
        ("evidence_reference", ""),
        ("evidence_reference", " "),
        ("evidence_reference", "x" * 513),
    ],
)
def test_invalid_observation_metadata(
    scenario,
    updated,
    observation,
    field,
    value,
):
    forged = observation.model_copy(
        update={field: value}
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


@pytest.mark.parametrize(
    "field",
    [
        "independent_query_confirmed",
        "record_identity_confirmed",
        "desired_record_confirmed",
    ],
)
@pytest.mark.parametrize(
    "value",
    [False, None, 1, "true"],
)
def test_exact_verification_flags_required(
    scenario,
    updated,
    observation,
    field,
    value,
):
    forged = observation.model_copy(
        update={field: value}
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


def test_reused_execution_evidence_rejected(
    scenario,
    updated,
    observation,
):
    forged = observation.model_copy(
        update={
            "evidence_reference":
                updated.evidence_reference
        }
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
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
def test_observation_request_mismatch(
    scenario,
    updated,
    observation,
    field,
    value,
):
    other = observation.request.model_copy(
        update={field: value}
    )

    forged = observation.model_copy(
        update={"request": other}
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"zone_id": "c" * 32},
        {"record_id": "d" * 32},
        {"name": "other.example.test"},
        {"content": "203.0.113.30"},
        {"ttl": 600},
        {"proxied": True, "ttl": 1},
    ],
)
def test_observed_record_mismatch(
    scenario,
    updated,
    observation,
    changes,
):
    record = DNSRecordSnapshot(
        **{
            **observation.observed_record.model_dump(),
            **changes,
        }
    )

    forged = observation.model_copy(
        update={"observed_record": record}
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


def test_previous_record_cannot_verify_success(
    scenario,
    updated,
    observation,
):
    forged = observation.model_copy(
        update={
            "observed_record":
                scenario["request"].previous_record
        }
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


def test_forged_proxy_boolean_rejected(
    scenario,
    updated,
    observation,
):
    record = observation.observed_record.model_copy(
        update={"proxied": 0}
    )

    forged = observation.model_copy(
        update={"observed_record": record}
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


@pytest.mark.parametrize(
    "offset",
    [-60, -1, 60],
)
def test_invalid_observation_timestamp(
    scenario,
    updated,
    observation,
    offset,
):
    forged = observation.model_copy(
        update={
            "checked_at": (
                updated.completed_at
                + timedelta(seconds=offset)
            )
        }
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


def test_naive_observation_timestamp(
    scenario,
    updated,
    observation,
):
    forged = observation.model_copy(
        update={"checked_at": datetime.now()}
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


def test_stale_request_blocks_verification(
    scenario,
    updated,
    observation,
):
    stale = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    assert_unknown(
        verify(
            scenario,
            updated.model_copy(
                update={"request": stale}
            ),
            observation.model_copy(
                update={"request": stale}
            ),
            request=stale,
        )
    )


def test_future_request_rejected(
    scenario,
    updated,
    observation,
):
    future = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    with pytest.raises(ValueError):
        verify(
            scenario,
            updated,
            observation,
            request=future,
        )


@pytest.mark.parametrize(
    "invalid_request",
    [None, {}, object(), "invalid"],
)
def test_invalid_request_rejected(
    scenario,
    updated,
    observation,
    invalid_request,
):
    with pytest.raises(ValueError):
        verify(
            scenario,
            updated,
            observation,
            request=invalid_request,
        )


def test_naive_request_rejected(
    scenario,
    updated,
    observation,
):
    invalid = scenario["request"].model_copy(
        update={"requested_at": datetime.now()}
    )

    with pytest.raises(ValueError):
        verify(
            scenario,
            updated,
            observation,
            request=invalid,
        )


@pytest.mark.parametrize(
    "field",
    [
        "expected_executor",
        "expected_verifier",
    ],
)
@pytest.mark.parametrize(
    "value",
    [
        "",
        " ",
        None,
        123,
        "x" * 129,
        "internal:forged",
    ],
)
def test_invalid_verifier_configuration(
    scenario,
    field,
    value,
):
    with pytest.raises(ValueError):
        make_verifier(
            scenario,
            **{field: value},
        )


def test_executor_and_verifier_must_differ(
    scenario,
):
    with pytest.raises(ValueError):
        make_verifier(
            scenario,
            expected_verifier=EXECUTOR_ID,
        )


def test_missing_configuration_rejected(
    scenario,
):
    with pytest.raises(ValueError):
        make_verifier(
            scenario,
            config=None,
        )


@pytest.mark.parametrize(
    "status",
    [
        CloudflareDNSVerificationStatus.UNKNOWN,
        CloudflareDNSVerificationStatus.NOT_VERIFIED,
    ],
)
def test_nonverified_status_cannot_claim_success(
    scenario,
    updated,
    observation,
    status,
):
    forged = observation.model_copy(
        update={"status": status}
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


def test_negative_result_requires_independent_query(
    scenario,
    updated,
    observation,
):
    forged = observation.model_copy(
        update={
            "status":
                CloudflareDNSVerificationStatus.NOT_VERIFIED,
            "observed_record":
                scenario["request"].previous_record,
            "independent_query_confirmed": False,
            "desired_record_confirmed": False,
        }
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


def test_negative_result_requires_record_identity(
    scenario,
    updated,
    observation,
):
    forged = observation.model_copy(
        update={
            "status":
                CloudflareDNSVerificationStatus.NOT_VERIFIED,
            "observed_record":
                scenario["request"].previous_record,
            "record_identity_confirmed": False,
            "desired_record_confirmed": False,
        }
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            forged,
        )
    )


def test_unconfigured_destination_blocks_verification(
    scenario,
    updated,
    observation,
):
    original = scenario["request"]

    desired = DNSRecordSnapshot(
        **{
            **original.desired_record.model_dump(),
            "content": "203.0.113.30",
        }
    )

    other = original.model_copy(
        update={"desired_record": desired}
    )

    execution = updated.model_copy(
        update={
            "request": other,
            "observed_record": desired,
        }
    )

    evidence = observation.model_copy(
        update={
            "request": other,
            "observed_record": desired,
        }
    )

    assert_unknown(
        verify(
            scenario,
            execution,
            evidence,
            request=other,
        )
    )


def test_unknown_observation_does_not_authorize_success(
    scenario,
    updated,
):
    evidence = CloudflareDNSVerificationResult(
        request=scenario["request"],
        status=CloudflareDNSVerificationStatus.UNKNOWN,
        verifier=VERIFIER_ID,
        checked_at=datetime.now(timezone.utc),
        reason="Independent evidence unavailable",
    )

    assert_unknown(
        verify(
            scenario,
            updated,
            evidence,
        )
    )


def test_repeated_missing_observation_remains_unknown(
    scenario,
    updated,
):
    verifier = make_verifier(scenario)

    for _ in range(3):
        result = verifier.verify(
            request=scenario["request"],
            execution=updated,
            observation=None,
        )

        assert_unknown(result)
