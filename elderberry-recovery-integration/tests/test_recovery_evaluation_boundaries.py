from datetime import datetime, timezone
from unittest.mock import Mock
from uuid import uuid4

import pytest

from app.core.safety import SafetyContext
from app.models.events import FailureEvent, FailureType
from app.models.readiness import ReadinessStatus, StandbyReadinessResult
from app.models.recovery import RecoveryStatus
from app.services.recovery_evaluation_service import evaluate_recovery_event


def make_event():
    return FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source="pytest-boundary",
        detected_at=datetime.now(timezone.utc),
        description="Readiness boundary test",
    )


def make_context():
    return SafetyContext(
        recovery_site_available=True,
        primary_fenced=True,
        replication_healthy=True,
    )


@pytest.mark.parametrize(
    "collector_result",
    [
        None,
        {"status": "READY", "ready": True},
        "READY",
        StandbyReadinessResult(
            status=ReadinessStatus.UNKNOWN,
            ready=True,
            reasons=["Inconsistent readiness"],
        ),
        StandbyReadinessResult(
            status=ReadinessStatus.READY,
            ready=False,
            reasons=["Inconsistent readiness"],
        ),
    ],
)
def test_invalid_readiness_evidence_fails_closed(collector_result):
    collector = Mock(return_value=collector_result)

    state, history = evaluate_recovery_event(
        make_event(),
        make_context(),
        readiness_provider=collector,
    )

    collector.assert_called_once_with()
    assert state.status == RecoveryStatus.HOLD
    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    ]


def test_missing_readiness_provider_fails_closed():
    state, history = evaluate_recovery_event(
        make_event(),
        make_context(),
        readiness_provider=None,
    )

    assert state.status == RecoveryStatus.HOLD
    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    ]
