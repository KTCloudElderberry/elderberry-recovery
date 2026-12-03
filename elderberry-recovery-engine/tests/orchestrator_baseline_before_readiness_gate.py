from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.core.orchestrator import process_failure_with_history
from app.core.safety import SafetyContext
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryMode, RecoveryStatus


@pytest.mark.parametrize(
    "mode,site,fenced,replication,expected",
    [
        (RecoveryMode.AUTO, True, True, True, RecoveryStatus.RECOVERING),
        (RecoveryMode.MANUAL, True, True, True, RecoveryStatus.WAITING_APPROVAL),
        (RecoveryMode.AUTO, False, True, True, RecoveryStatus.HOLD),
        (RecoveryMode.AUTO, True, False, True, RecoveryStatus.HOLD),
        (RecoveryMode.AUTO, True, True, False, RecoveryStatus.HOLD),
    ],
)
def test_existing_orchestrator_behavior(
    mode, site, fenced, replication, expected
):
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source="pytest-baseline",
        detected_at=datetime.now(timezone.utc),
        description="Mock failure event",
    )

    context = SafetyContext(
        recovery_site_available=site,
        primary_fenced=fenced,
        replication_healthy=replication,
    )

    state, history = process_failure_with_history(
        event, context, mode
    )

    assert state.status == expected
    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        expected,
    ]
