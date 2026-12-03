"""Test evidence freshness and phase-specific safety checks."""

from datetime import datetime, timedelta, timezone

import pytest

from app.models.trusted_safety import (
    SafetyCheckEvidence,
    SafetyCheckStatus,
    TrustedSafetyEvidence,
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


EVENT_ID = "evidence-event-001"
INCIDENT_ID = "evidence-incident-001"

BEFORE_FENCING = RevalidationPhase.BEFORE_FENCING
BEFORE_PROMOTION = RevalidationPhase.BEFORE_PROMOTION

PASS = SafetyCheckStatus.PASS
FAIL = SafetyCheckStatus.FAIL
UNKNOWN = SafetyCheckStatus.UNKNOWN

CHECK_NAMES = (
    "recovery_site",
    "primary_fencing",
    "replication",
    "standby_readiness",
)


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


def make_provider(statuses=None, offsets=None):
    statuses = statuses or {}
    offsets = offsets or {}

    def collector(name):
        def collect(incident_id):
            return SafetyCheckEvidence(
                status=statuses.get(name, PASS),
                provider=f"synthetic:{name}",
                checked_at=(
                    datetime.now(timezone.utc)
                    + offsets.get(name, timedelta())
                ),
            )

        return collect

    return TrustedInfrastructureProvider(
        recovery_site=collector("recovery_site"),
        primary_fencing=collector("primary_fencing"),
        replication=collector("replication"),
        standby_readiness=collector("standby_readiness"),
    )


def revalidate(provider, phase=BEFORE_FENCING):
    return revalidate_before_execution(
        event_id=EVENT_ID,
        incident_id=INCIDENT_ID,
        phase=phase,
        provider=provider,
    )


def assert_blocked(result):
    assert result.status == RevalidationStatus.BLOCKED
    assert result.reason


def test_fresh_evidence_passes(valid_context):
    result = revalidate(make_provider())

    assert result.status == RevalidationStatus.PASSED
    assert "execution authority is not granted" in result.reason


@pytest.mark.parametrize(
    "name",
    [
        "recovery_site",
        "replication",
        "standby_readiness",
    ],
)
@pytest.mark.parametrize(
    "status",
    [FAIL, UNKNOWN],
)
def test_before_fencing_required_checks(
    valid_context,
    name,
    status,
):
    result = revalidate(
        make_provider(statuses={name: status})
    )

    assert_blocked(result)
    assert result.reason == f"{name} check is not PASS"


@pytest.mark.parametrize(
    "status",
    [FAIL, UNKNOWN],
)
def test_before_fencing_does_not_require_completed_fencing(
    valid_context,
    status,
):
    result = revalidate(
        make_provider(
            statuses={"primary_fencing": status},
        )
    )

    assert result.status == RevalidationStatus.PASSED
    assert "execution authority is not granted" in result.reason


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
    "status",
    [FAIL, UNKNOWN],
)
def test_before_promotion_requires_all_checks(
    valid_context,
    name,
    status,
):
    valid_context["status"] = "RECOVERING"

    result = revalidate(
        make_provider(statuses={name: status}),
        phase=BEFORE_PROMOTION,
    )

    assert_blocked(result)


def test_before_promotion_fresh_evidence_passes(
    valid_context,
):
    valid_context["status"] = "RECOVERING"

    result = revalidate(
        make_provider(),
        phase=BEFORE_PROMOTION,
    )

    assert result.status == RevalidationStatus.PASSED
    assert "execution authority is not granted" in result.reason


@pytest.mark.parametrize(
    "name",
    [
        "recovery_site",
        "primary_fencing",
        "replication",
        "standby_readiness",
    ],
)
def test_old_check_timestamp_blocked(
    valid_context,
    name,
):
    result = revalidate(
        make_provider(
            offsets={
                name: -timedelta(seconds=60),
            },
        )
    )

    assert_blocked(result)
    assert result.reason == (
        "Evidence predates current revalidation"
    )


@pytest.mark.parametrize(
    "name",
    [
        "recovery_site",
        "primary_fencing",
        "replication",
        "standby_readiness",
    ],
)
def test_future_check_timestamp_blocked(
    valid_context,
    name,
):
    result = revalidate(
        make_provider(
            offsets={
                name: timedelta(minutes=5),
            },
        )
    )

    assert_blocked(result)
    assert result.reason == (
        "Evidence timestamp is in the future"
    )


def test_recent_but_previous_evidence_blocked(
    valid_context,
):
    result = revalidate(
        make_provider(
            offsets={
                "replication": -timedelta(seconds=1),
            },
        )
    )

    assert_blocked(result)
    assert result.reason == (
        "Evidence predates current revalidation"
    )


def test_wrong_incident_evidence_blocked(
    valid_context,
    monkeypatch,
):
    original = TrustedInfrastructureProvider.collect

    def collect_wrong_incident(self, incident_id):
        evidence = original(self, incident_id)

        return evidence.model_copy(
            update={"incident_id": "different-incident"}
        )

    monkeypatch.setattr(
        TrustedInfrastructureProvider,
        "collect",
        collect_wrong_incident,
    )

    result = revalidate(make_provider())

    assert_blocked(result)
    assert result.reason == "Evidence incident does not match"


def test_naive_collection_timestamp_blocked(
    valid_context,
    monkeypatch,
):
    original = TrustedInfrastructureProvider.collect

    def collect_naive_timestamp(self, incident_id):
        evidence = original(self, incident_id)

        return evidence.model_copy(
            update={
                "collected_at": datetime.now(),
            }
        )

    monkeypatch.setattr(
        TrustedInfrastructureProvider,
        "collect",
        collect_naive_timestamp,
    )

    result = revalidate(make_provider())

    assert_blocked(result)
    assert result.reason == (
        "Evidence timestamp lacks timezone"
    )


def test_check_after_collection_timestamp_blocked(
    valid_context,
    monkeypatch,
):
    original = TrustedInfrastructureProvider.collect

    def collect_invalid_order(self, incident_id):
        evidence = original(self, incident_id)

        return evidence.model_copy(
            update={
                "collected_at": (
                    evidence.recovery_site.checked_at
                ),
                "standby_readiness": (
                    evidence.standby_readiness.model_copy(
                        update={
                            "checked_at": (
                                evidence.collected_at
                                + timedelta(microseconds=1)
                            ),
                        }
                    )
                ),
            }
        )

    monkeypatch.setattr(
        TrustedInfrastructureProvider,
        "collect",
        collect_invalid_order,
    )

    result = revalidate(make_provider())

    assert_blocked(result)


def test_revalidation_duration_limit(
    valid_context,
    monkeypatch,
):
    start = datetime.now(timezone.utc)

    class SyntheticClockMeta(type):
        def __instancecheck__(cls, instance):
            return isinstance(instance, datetime)

    class SyntheticClock(
        datetime,
        metaclass=SyntheticClockMeta,
    ):
        calls = 0

        @classmethod
        def now(cls, tz=None):
            cls.calls += 1

            if cls.calls == 1:
                return start

            return start + timedelta(seconds=31)

    monkeypatch.setattr(
        service,
        "datetime",
        SyntheticClock,
    )

    result = revalidate(make_provider())

    assert_blocked(result)
    assert result.reason == (
        "Revalidation exceeded evidence age limit"
    )


def test_clock_moving_backwards_blocked(
    valid_context,
    monkeypatch,
):
    start = datetime.now(timezone.utc)

    class SyntheticClockMeta(type):
        def __instancecheck__(cls, instance):
            return isinstance(instance, datetime)

    class SyntheticClock(
        datetime,
        metaclass=SyntheticClockMeta,
    ):
        calls = 0

        @classmethod
        def now(cls, tz=None):
            cls.calls += 1

            if cls.calls == 1:
                return start

            return start - timedelta(seconds=1)

    monkeypatch.setattr(
        service,
        "datetime",
        SyntheticClock,
    )

    result = revalidate(make_provider())

    assert_blocked(result)
    assert result.reason == (
        "Clock moved backwards during revalidation"
    )


def test_infrastructure_deterioration_blocks_revalidation(
    valid_context,
):
    statuses = {"replication": PASS}

    provider = make_provider(statuses=statuses)

    first = revalidate(provider)

    assert first.status == RevalidationStatus.PASSED

    statuses["replication"] = FAIL

    second = revalidate(provider)

    assert_blocked(second)
    assert second.reason == "replication check is not PASS"


def test_provider_recollects_on_every_revalidation(
    valid_context,
):
    calls = []

    def collector(incident_id):
        calls.append(incident_id)

        return SafetyCheckEvidence(
            status=PASS,
            provider="synthetic:counter",
            checked_at=datetime.now(timezone.utc),
        )

    provider = TrustedInfrastructureProvider(
        recovery_site=collector,
        primary_fencing=collector,
        replication=collector,
        standby_readiness=collector,
    )

    first = revalidate(provider)
    second = revalidate(provider)

    assert first.status == RevalidationStatus.PASSED
    assert second.status == RevalidationStatus.PASSED

    assert calls == [INCIDENT_ID] * 8
