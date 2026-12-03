from datetime import datetime, timezone
from unittest.mock import Mock
from uuid import uuid4

import pytest

from app.core.safety import SafetyContext
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryMode, RecoveryStatus
from app.services.recovery_evaluation_service import evaluate_recovery_event


def make_event():
    return FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.RECOVERY_UNAVAILABLE,
        source="pytest-recovery-unavailable",
        detected_at=datetime.now(timezone.utc),
        description="Recovery unavailable safety test",
    )


@pytest.mark.parametrize("mode", [RecoveryMode.AUTO, RecoveryMode.MANUAL])
@pytest.mark.parametrize("site_available", [True, False])
@pytest.mark.parametrize("primary_fenced", [True, False])
@pytest.mark.parametrize("replication_healthy", [True, False])
def test_recovery_unavailable_always_holds(
    mode,
    site_available,
    primary_fenced,
    replication_healthy,
):
    collector = Mock()

    context = SafetyContext(
        recovery_site_available=site_available,
        primary_fenced=primary_fenced,
        replication_healthy=replication_healthy,
    )

    state, history = evaluate_recovery_event(
        make_event(),
        context,
        mode=mode,
        readiness_provider=collector,
    )

    collector.assert_not_called()

    assert state.status == RecoveryStatus.HOLD
    assert state.reason == "Recovery site unavailable"

    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    ]
