from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.core.orchestrator import process_failure_with_history
from app.core.safety import SafetyContext
from app.models.events import FailureEvent, FailureType
from app.models.readiness import ReadinessStatus, StandbyReadinessResult
from app.models.recovery import RecoveryStatus


@pytest.mark.parametrize(
    "status,ready,expected_reason",
    [
        (ReadinessStatus.READY, True, "trusted infrastructure evidence"),
        (ReadinessStatus.NOT_READY, False, "not ready"),
        (ReadinessStatus.UNKNOWN, False, "could not be verified"),
    ],
)
def test_site_outage_readiness_injection_remains_hold(
    status, ready, expected_reason
):
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source="pytest-readiness-injection",
        detected_at=datetime.now(timezone.utc),
        description="Primary site outage",
    )

    context = SafetyContext(
        recovery_site_available=True,
        primary_fenced=True,
        replication_healthy=True,
    )

    readiness = StandbyReadinessResult(
        status=status,
        ready=ready,
        reasons=["Test-only standby evidence"],
    )

    state, history = process_failure_with_history(
        event,
        context,
        readiness=readiness,
    )

    assert state.status == RecoveryStatus.HOLD
    assert expected_reason in state.reason
    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    ]


def test_recovery_unavailable_cannot_be_overridden_by_ready_standby():
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.RECOVERY_UNAVAILABLE,
        source="pytest-readiness-injection",
        detected_at=datetime.now(timezone.utc),
        description="Recovery site unavailable",
    )

    context = SafetyContext(
        recovery_site_available=True,
        primary_fenced=True,
        replication_healthy=True,
    )

    readiness = StandbyReadinessResult(
        status=ReadinessStatus.READY,
        ready=True,
        reasons=["Test-only standby evidence"],
    )

    state, history = process_failure_with_history(
        event,
        context,
        readiness=readiness,
    )

    assert state.status == RecoveryStatus.HOLD
    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    ]
