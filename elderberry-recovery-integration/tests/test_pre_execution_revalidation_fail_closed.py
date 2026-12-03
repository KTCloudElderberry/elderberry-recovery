"""Test fail-closed pre-execution revalidation behavior."""

from datetime import datetime, timedelta, timezone
import sqlite3

import pytest

from app.core.auto_safety_gate import (
    AutoSafetyDecision,
    AutoSafetyStatus,
)
from app.core.auto_execution_gate import (
    AutoExecutionStatus,
    evaluate_auto_execution,
)
from app.models.trusted_safety import (
    SafetyCheckEvidence,
    SafetyCheckStatus,
)
from app.services.trusted_infrastructure_provider import (
    TrustedInfrastructureProvider,
)
from app.services import pre_execution_revalidation as service
from app.services.pre_execution_revalidation import (
    RevalidationPhase,
    RevalidationStatus,
    revalidate_before_execution,
)


EVENT_ID = "fail-closed-event-001"
INCIDENT_ID = "fail-closed-incident-001"

BEFORE_FENCING = RevalidationPhase.BEFORE_FENCING
BEFORE_PROMOTION = RevalidationPhase.BEFORE_PROMOTION


@pytest.fixture
def valid_context(monkeypatch):
    context = {
        "event_id": EVENT_ID,
        "incident_id": INCIDENT_ID,
        "failure_type": "SITE_OUTAGE",
        "status": "VALIDATING",
        "incident_status": "OPEN",
        "lock_owner": EVENT_ID,
        "lock_acquired_at": (
            datetime.now(timezone.utc)
            - timedelta(seconds=1)
        ).isoformat(),
    }

    monkeypatch.setattr(
        service,
        "_read_execution_context",
        lambda event_id: dict(context),
    )

    return context


def passing_collector(incident_id):
    return SafetyCheckEvidence(
        status=SafetyCheckStatus.PASS,
        provider="synthetic:fail-closed",
        checked_at=datetime.now(timezone.utc),
    )


def failing_collector(incident_id):
    raise TimeoutError(
        "Synthetic collector timeout"
    )


def invalid_collector(incident_id):
    return {"status": "PASS"}


def make_provider(**overrides):
    collectors = {
        "recovery_site": passing_collector,
        "primary_fencing": passing_collector,
        "replication": passing_collector,
        "standby_readiness": passing_collector,
    }

    collectors.update(overrides)

    return TrustedInfrastructureProvider(
        **collectors
    )


def revalidate(
    provider,
    event_id=EVENT_ID,
    incident_id=INCIDENT_ID,
    phase=BEFORE_FENCING,
):
    return revalidate_before_execution(
        event_id=event_id,
        incident_id=incident_id,
        phase=phase,
        provider=provider,
    )


def assert_blocked(result):
    assert result.status == RevalidationStatus.BLOCKED
    assert result.reason


def test_missing_provider_blocked(valid_context):
    result = revalidate(None)

    assert_blocked(result)

    assert result.reason == (
        "Internal infrastructure provider is unavailable"
    )


@pytest.mark.parametrize(
    "provider",
    [
        {},
        "invalid-provider",
        True,
        123,
        object(),
    ],
)
def test_invalid_provider_blocked(
    valid_context,
    provider,
):
    result = revalidate(provider)

    assert_blocked(result)

    assert result.reason == (
        "Internal infrastructure provider is unavailable"
    )


def test_provider_exception_blocked(
    valid_context,
    monkeypatch,
):
    def raise_error(self, incident_id):
        raise RuntimeError(
            "Synthetic provider failure"
        )

    monkeypatch.setattr(
        TrustedInfrastructureProvider,
        "collect",
        raise_error,
    )

    result = revalidate(make_provider())

    assert_blocked(result)

    assert result.reason == (
        "Pre-execution safety revalidation failed"
    )


@pytest.mark.parametrize(
    "invalid_evidence",
    [
        None,
        {},
        True,
        "invalid-evidence",
        object(),
    ],
)
def test_invalid_evidence_blocked(
    valid_context,
    monkeypatch,
    invalid_evidence,
):
    monkeypatch.setattr(
        TrustedInfrastructureProvider,
        "collect",
        lambda self, incident_id: invalid_evidence,
    )

    result = revalidate(make_provider())

    assert_blocked(result)

    assert result.reason == (
        "Invalid infrastructure evidence"
    )


@pytest.mark.parametrize(
    "name",
    [
        "recovery_site",
        "replication",
        "standby_readiness",
    ],
)
@pytest.mark.parametrize(
    "collector",
    [
        None,
        failing_collector,
        invalid_collector,
    ],
)
def test_required_collector_failure_before_fencing(
    valid_context,
    name,
    collector,
):
    result = revalidate(
        make_provider(**{name: collector})
    )

    assert_blocked(result)


@pytest.mark.parametrize(
    "name",
    [
        "recovery_site",
        "primary_fencing",
        "replication",
        "standby_readiness",
    ],
)
@pytest.mark.parametrize(
    "collector",
    [
        None,
        failing_collector,
        invalid_collector,
    ],
)
def test_required_collector_failure_before_promotion(
    valid_context,
    name,
    collector,
):
    valid_context["status"] = "RECOVERING"

    result = revalidate(
        make_provider(**{name: collector}),
        phase=BEFORE_PROMOTION,
    )

    assert_blocked(result)


def test_initial_db_read_error_blocked(
    valid_context,
    monkeypatch,
):
    calls = []

    def broken_read(event_id):
        raise sqlite3.OperationalError(
            "Synthetic database failure"
        )

    def collector(incident_id):
        calls.append(incident_id)

        return passing_collector(incident_id)

    monkeypatch.setattr(
        service,
        "_read_execution_context",
        broken_read,
    )

    result = revalidate(
        make_provider(
            recovery_site=collector,
        )
    )

    assert_blocked(result)

    assert result.reason == (
        "Pre-execution safety revalidation failed"
    )

    assert calls == []


def test_second_db_read_error_blocked(
    valid_context,
    monkeypatch,
):
    calls = []

    def read_context(event_id):
        calls.append(event_id)

        if len(calls) == 1:
            return dict(valid_context)

        raise sqlite3.OperationalError(
            "Synthetic second read failure"
        )

    monkeypatch.setattr(
        service,
        "_read_execution_context",
        read_context,
    )

    result = revalidate(make_provider())

    assert_blocked(result)

    assert result.reason == (
        "Pre-execution safety revalidation failed"
    )

    assert calls == [EVENT_ID, EVENT_ID]


def test_safety_assessment_exception_blocked(
    valid_context,
    monkeypatch,
):
    valid_context["status"] = "RECOVERING"

    def broken_assessment(**kwargs):
        raise RuntimeError(
            "Synthetic assessment failure"
        )

    monkeypatch.setattr(
        service,
        "assess_auto_safety",
        broken_assessment,
    )

    result = revalidate(
        make_provider(),
        phase=BEFORE_PROMOTION,
    )

    assert_blocked(result)

    assert result.reason == (
        "Pre-execution safety revalidation failed"
    )


@pytest.mark.parametrize(
    "identifier",
    [
        None,
        "",
        "   ",
        123,
        "x" * 129,
    ],
)
def test_invalid_event_identifier_rejected(
    valid_context,
    identifier,
):
    with pytest.raises(
        ValueError,
        match="Invalid recovery identifier",
    ):
        revalidate(
            make_provider(),
            event_id=identifier,
        )


@pytest.mark.parametrize(
    "identifier",
    [
        None,
        "",
        "   ",
        123,
        "x" * 129,
    ],
)
def test_invalid_incident_identifier_rejected(
    valid_context,
    identifier,
):
    with pytest.raises(
        ValueError,
        match="Invalid recovery identifier",
    ):
        revalidate(
            make_provider(),
            incident_id=identifier,
        )


@pytest.mark.parametrize(
    "phase",
    [
        None,
        "",
        "BEFORE_FENCING",
        "BEFORE_PROMOTION",
        "INVALID_PHASE",
        123,
    ],
)
def test_invalid_phase_rejected(
    valid_context,
    phase,
):
    with pytest.raises(
        ValueError,
        match="Invalid revalidation phase",
    ):
        revalidate(
            make_provider(),
            phase=phase,
        )


@pytest.mark.parametrize(
    "phase",
    [
        BEFORE_FENCING,
        BEFORE_PROMOTION,
    ],
)
def test_revalidation_pass_does_not_enable_execution(
    valid_context,
    phase,
):
    if phase == BEFORE_PROMOTION:
        valid_context["status"] = "RECOVERING"

    result = revalidate(
        make_provider(),
        phase=phase,
    )

    assert result.status == RevalidationStatus.PASSED

    assert (
        "execution authority is not granted"
        in result.reason
    )

    assessment = AutoSafetyDecision(
        status=AutoSafetyStatus.ELIGIBLE,
        reason="Synthetic eligible assessment",
    )

    execution = evaluate_auto_execution(
        assessment
    )

    assert execution.status == (
        AutoExecutionStatus.BLOCKED
    )


def test_revalidation_result_is_not_execution_authority(
    valid_context,
):
    result = revalidate(make_provider())

    assert result.status == RevalidationStatus.PASSED

    execution = evaluate_auto_execution(result)

    assert execution.status == (
        AutoExecutionStatus.BLOCKED
    )
