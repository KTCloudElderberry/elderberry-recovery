"""Unit tests for metadata-only AUTO safety assessment."""

from datetime import datetime, timedelta, timezone

import pytest

from app.core.auto_safety_gate import (
    AutoSafetyStatus,
    assess_auto_safety,
)
from app.models.events import FailureType
from app.models.trusted_safety import TrustedSafetyEvidence


NOW = datetime(2026, 11, 23, 12, 0, tzinfo=timezone.utc)


def make_evidence(
    status="PASS",
    checked_at=None,
    incident_id="incident-1",
):
    timestamp = checked_at if checked_at is not None else NOW

    def check():
        return {
            "status": status,
            "provider": "test-provider",
            "checked_at": timestamp,
        }

    return TrustedSafetyEvidence.model_validate({
        "incident_id": incident_id,
        "recovery_site": check(),
        "primary_fencing": check(),
        "replication": check(),
        "standby_readiness": check(),
        "collected_at": timestamp,
    })


def assess(evidence, **overrides):
    arguments = {
        "incident_id": "incident-1",
        "failure_type": FailureType.SITE_OUTAGE,
        "incident_open": True,
        "evidence": evidence,
        "now": NOW,
    }
    arguments.update(overrides)
    return assess_auto_safety(**arguments)


def test_valid_metadata_is_eligible_not_authorized():
    decision = assess(make_evidence())

    assert decision.status == AutoSafetyStatus.ELIGIBLE
    assert not hasattr(decision, "authorized")
    assert not hasattr(decision, "execute")


def test_missing_evidence_blocked():
    assert assess(None).status == AutoSafetyStatus.BLOCKED


def test_recovery_unavailable_blocked():
    decision = assess(
        make_evidence(),
        failure_type=FailureType.RECOVERY_UNAVAILABLE,
    )
    assert decision.status == AutoSafetyStatus.BLOCKED


def test_closed_incident_blocked():
    assert assess(
        make_evidence(),
        incident_open=False,
    ).status == AutoSafetyStatus.BLOCKED


def test_incident_mismatch_blocked():
    assert assess(
        make_evidence(incident_id="different"),
    ).status == AutoSafetyStatus.BLOCKED


@pytest.mark.parametrize("field", [
    "recovery_site",
    "primary_fencing",
    "replication",
    "standby_readiness",
])
@pytest.mark.parametrize("status", ["FAIL", "UNKNOWN"])
def test_non_pass_checks_blocked(field, status):
    evidence = make_evidence()
    setattr(
        getattr(evidence, field),
        "status",
        status,
    )
    assert assess(evidence).status == AutoSafetyStatus.BLOCKED


def test_stale_evidence_blocked():
    evidence = make_evidence(
        checked_at=NOW - timedelta(seconds=31),
    )
    assert assess(evidence).status == AutoSafetyStatus.BLOCKED


def test_future_evidence_blocked():
    evidence = make_evidence(
        checked_at=NOW + timedelta(seconds=1),
    )
    assert assess(evidence).status == AutoSafetyStatus.BLOCKED


def test_exactly_thirty_seconds_allowed_as_metadata():
    evidence = make_evidence(
        checked_at=NOW - timedelta(seconds=30),
    )
    assert assess(evidence).status == AutoSafetyStatus.ELIGIBLE


def test_naive_evidence_timestamp_blocked():
    evidence = make_evidence(
        checked_at=NOW.replace(tzinfo=None),
    )
    assert assess(evidence).status == AutoSafetyStatus.BLOCKED


def test_naive_current_time_blocked():
    assert assess(
        make_evidence(),
        now=NOW.replace(tzinfo=None),
    ).status == AutoSafetyStatus.BLOCKED


def test_stale_single_check_blocked():
    evidence = make_evidence()
    evidence.primary_fencing.checked_at = (
        NOW - timedelta(seconds=31)
    )
    assert assess(evidence).status == AutoSafetyStatus.BLOCKED


def test_future_collected_at_blocked():
    evidence = make_evidence()
    evidence.collected_at = NOW + timedelta(seconds=1)
    assert assess(evidence).status == AutoSafetyStatus.BLOCKED
