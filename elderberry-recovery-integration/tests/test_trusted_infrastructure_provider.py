"""Unit tests for internal safety evidence collection."""

from datetime import datetime, timedelta, timezone

import pytest

from app.core.auto_execution_gate import (
    AutoExecutionStatus,
    evaluate_auto_execution,
)
from app.core.auto_safety_gate import (
    AutoSafetyStatus,
    assess_auto_safety,
)
from app.models.events import FailureType
from app.models.trusted_safety import (
    SafetyCheckEvidence,
    SafetyCheckStatus,
)
from app.services.trusted_infrastructure_provider import (
    TrustedInfrastructureProvider,
)


FIELDS = (
    "recovery_site",
    "primary_fencing",
    "replication",
    "standby_readiness",
)


def make_check(
    status=SafetyCheckStatus.PASS,
    checked_at=None,
):
    return SafetyCheckEvidence(
        status=status,
        provider="unit-test-collector",
        checked_at=(
            checked_at
            if checked_at is not None
            else datetime.now(timezone.utc)
        ),
        reason="Unit test evidence",
    )


def make_provider(collector):
    return TrustedInfrastructureProvider(
        **{name: collector for name in FIELDS}
    )


def assess(evidence):
    return assess_auto_safety(
        incident_id="incident-test",
        failure_type=FailureType.SITE_OUTAGE,
        incident_open=True,
        evidence=evidence,
    )


def test_missing_all_collectors():
    evidence = TrustedInfrastructureProvider().collect(
        "incident-test"
    )

    for name in FIELDS:
        assert getattr(evidence, name).status == (
            SafetyCheckStatus.UNKNOWN
        )


def test_all_collectors_pass():
    provider = make_provider(lambda _: make_check())
    evidence = provider.collect("incident-test")

    for name in FIELDS:
        assert getattr(evidence, name).status == (
            SafetyCheckStatus.PASS
        )


def test_partial_collector_configuration():
    provider = TrustedInfrastructureProvider(
        recovery_site=lambda _: make_check()
    )

    evidence = provider.collect("incident-test")

    assert evidence.recovery_site.status == (
        SafetyCheckStatus.PASS
    )

    for name in FIELDS[1:]:
        assert getattr(evidence, name).status == (
            SafetyCheckStatus.UNKNOWN
        )


def test_collector_exception_returns_unknown():
    def broken(_):
        raise RuntimeError("Synthetic failure")

    provider = make_provider(broken)
    evidence = provider.collect("incident-test")

    for name in FIELDS:
        assert getattr(evidence, name).status == (
            SafetyCheckStatus.UNKNOWN
        )


@pytest.mark.parametrize(
    "invalid",
    [None, True, 1, "PASS", {"status": "PASS"}],
)
def test_invalid_collector_result(invalid):
    provider = make_provider(lambda _: invalid)
    evidence = provider.collect("incident-test")

    for name in FIELDS:
        assert getattr(evidence, name).status == (
            SafetyCheckStatus.UNKNOWN
        )


def test_invalid_model_data_returns_unknown():
    invalid = make_check()
    invalid.provider = ""

    provider = make_provider(lambda _: invalid)
    evidence = provider.collect("incident-test")

    for name in FIELDS:
        assert getattr(evidence, name).status == (
            SafetyCheckStatus.UNKNOWN
        )


@pytest.mark.parametrize(
    "status",
    [SafetyCheckStatus.FAIL, SafetyCheckStatus.UNKNOWN],
)
def test_non_pass_status_preserved(status):
    provider = make_provider(
        lambda _: make_check(status=status)
    )

    evidence = provider.collect("incident-test")

    for name in FIELDS:
        assert getattr(evidence, name).status == status

    assert assess(evidence).status == (
        AutoSafetyStatus.BLOCKED
    )


def test_incident_id_forwarded():
    received = []

    def collector(incident_id):
        received.append(incident_id)
        return make_check()

    evidence = make_provider(collector).collect(
        "incident-test"
    )

    assert evidence.incident_id == "incident-test"
    assert received == ["incident-test"] * 4


@pytest.mark.parametrize(
    "incident_id",
    [None, 1, "", "   ", "x" * 129],
)
def test_invalid_incident_id_rejected(incident_id):
    def unexpected(_):
        pytest.fail("Collector must not be called")

    provider = make_provider(unexpected)

    with pytest.raises(ValueError):
        provider.collect(incident_id)


def test_original_timestamp_preserved():
    timestamp = datetime.now(timezone.utc) - timedelta(
        seconds=10
    )

    provider = make_provider(
        lambda _: make_check(checked_at=timestamp)
    )

    evidence = provider.collect("incident-test")

    for name in FIELDS:
        assert getattr(evidence, name).checked_at == timestamp


def test_collector_result_is_copied():
    original = make_check()

    evidence = make_provider(
        lambda _: original
    ).collect("incident-test")

    original.status = SafetyCheckStatus.FAIL

    for name in FIELDS:
        assert getattr(evidence, name).status == (
            SafetyCheckStatus.PASS
        )


def test_stale_evidence_blocked():
    timestamp = datetime.now(timezone.utc) - timedelta(
        seconds=60
    )

    provider = make_provider(
        lambda _: make_check(checked_at=timestamp)
    )

    evidence = provider.collect("incident-test")

    assert assess(evidence).status == (
        AutoSafetyStatus.BLOCKED
    )


def test_future_evidence_blocked():
    timestamp = datetime.now(timezone.utc) + timedelta(
        seconds=60
    )

    provider = make_provider(
        lambda _: make_check(checked_at=timestamp)
    )

    evidence = provider.collect("incident-test")

    assert assess(evidence).status == (
        AutoSafetyStatus.BLOCKED
    )


def test_valid_evidence_is_eligible():
    evidence = make_provider(
        lambda _: make_check()
    ).collect("incident-test")

    assert assess(evidence).status == (
        AutoSafetyStatus.ELIGIBLE
    )


def test_execution_gate_remains_blocked():
    evidence = make_provider(
        lambda _: make_check()
    ).collect("incident-test")

    assessment = assess(evidence)

    assert assessment.status == AutoSafetyStatus.ELIGIBLE

    execution = evaluate_auto_execution(assessment)

    assert execution.status == AutoExecutionStatus.BLOCKED


def test_exception_details_are_not_exposed():
    secret_marker = "SYNTHETIC_SECRET_MARKER"

    def broken(_):
        raise RuntimeError(secret_marker)

    evidence = make_provider(broken).collect(
        "incident-test"
    )

    assert secret_marker not in evidence.model_dump_json()

    for name in FIELDS:
        assert getattr(evidence, name).status == (
            SafetyCheckStatus.UNKNOWN
        )
