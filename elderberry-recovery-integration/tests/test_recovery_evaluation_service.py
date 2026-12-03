from datetime import datetime, timezone
from uuid import uuid4
from unittest.mock import Mock

import pytest

from app.core.safety import SafetyContext
from app.models.events import FailureEvent, FailureType
from app.models.readiness import ReadinessStatus, StandbyReadinessResult
from app.models.recovery import RecoveryStatus
from app.services.recovery_evaluation_service import evaluate_recovery_event


def make_event(failure_type):
    return FailureEvent(
        event_id=uuid4(),
        failure_type=failure_type,
        source="pytest-evaluation-service",
        detected_at=datetime.now(timezone.utc),
        description="Recovery evaluation test",
    )


def make_context(allowed=True):
    return SafetyContext(
        recovery_site_available=allowed,
        primary_fenced=allowed,
        replication_healthy=allowed,
    )


def test_site_outage_ready_still_holds():
    collector = Mock(return_value=StandbyReadinessResult(
        status=ReadinessStatus.READY,
        ready=True,
        reasons=["Mock collector evidence"],
    ))

    state, history = evaluate_recovery_event(
        make_event(FailureType.SITE_OUTAGE),
        make_context(),
        readiness_provider=collector,
    )

    collector.assert_called_once_with()
    assert state.status == RecoveryStatus.HOLD
    assert "trusted infrastructure evidence" in state.reason
    assert [item.status for item in history] == [
        RecoveryStatus.DETECTED,
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    ]


def test_collector_exception_fails_closed():
    collector = Mock(side_effect=RuntimeError("Collector unavailable"))

    state, _ = evaluate_recovery_event(
        make_event(FailureType.SITE_OUTAGE),
        make_context(),
        readiness_provider=collector,
    )

    collector.assert_called_once_with()
    assert state.status == RecoveryStatus.HOLD
    assert "could not be verified" in state.reason


def test_recovery_unavailable_skips_collector():
    collector = Mock()

    state, _ = evaluate_recovery_event(
        make_event(FailureType.RECOVERY_UNAVAILABLE),
        make_context(),
        readiness_provider=collector,
    )

    collector.assert_not_called()
    assert state.status == RecoveryStatus.HOLD
    assert state.reason == "Recovery site unavailable"


def test_policy_denial_skips_collector():
    collector = Mock()

    state, _ = evaluate_recovery_event(
        make_event(FailureType.SITE_OUTAGE),
        make_context(allowed=False),
        readiness_provider=collector,
    )

    collector.assert_not_called()
    assert state.status == RecoveryStatus.HOLD
