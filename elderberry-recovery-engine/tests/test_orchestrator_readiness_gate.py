from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.core.orchestrator import process_failure_with_history
from app.core.safety import SafetyContext
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryMode, RecoveryStatus


@pytest.mark.parametrize("mode", [RecoveryMode.AUTO, RecoveryMode.MANUAL])
def test_mock_safety_cannot_authorize_recovery(mode):
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source="pytest-readiness-gate",
        detected_at=datetime.now(timezone.utc),
        description="Mock site outage",
    )

    context = SafetyContext(
        recovery_site_available=True,
        primary_fenced=True,
        replication_healthy=True,
    )

    state, history = process_failure_with_history(event, context, mode)

    assert state.status == RecoveryStatus.HOLD
    assert "could not be verified" in state.reason
    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    ]


def test_recovery_unavailable_remains_hold():
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.RECOVERY_UNAVAILABLE,
        source="pytest-readiness-gate",
        detected_at=datetime.now(timezone.utc),
        description="Recovery site unavailable",
    )

    context = SafetyContext(
        recovery_site_available=True,
        primary_fenced=True,
        replication_healthy=True,
    )

    state, history = process_failure_with_history(event, context)

    assert state.status == RecoveryStatus.HOLD
    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    ]
