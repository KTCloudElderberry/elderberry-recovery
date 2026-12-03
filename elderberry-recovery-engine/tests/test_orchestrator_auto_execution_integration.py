"""AUTO execution gate integration tests.

Mocks are scoped to tests only. No infrastructure is executed.
"""

from datetime import datetime, timezone
from uuid import uuid4
from unittest.mock import patch

from app.core.orchestrator import process_failure_with_history
from app.core.readiness_safety_gate import ReadinessGateDecision
from app.core.auto_execution_gate import (
    AutoExecutionDecision,
    AutoExecutionStatus,
)
from app.core.safety import SafetyContext
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryMode, RecoveryStatus


def make_event():
    return FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source="test",
        detected_at=datetime.now(timezone.utc),
        description="Isolated test event",
    )


def make_context():
    return SafetyContext(
        recovery_site_available=True,
        primary_fenced=True,
        replication_healthy=True,
    )


def test_auto_execution_gate_called_for_recovering_candidate():
    mock_readiness = ReadinessGateDecision(
        allowed=True,
        next_status=RecoveryStatus.RECOVERING,
        reason="Test-only readiness override",
    )

    with patch(
        "app.core.orchestrator.evaluate_readiness_gate",
        return_value=mock_readiness,
    ), patch(
        "app.core.orchestrator.evaluate_auto_execution",
        return_value=AutoExecutionDecision(
            status=AutoExecutionStatus.BLOCKED,
            reason="Execution blocked by test gate",
        ),
    ) as execution_gate:
        state, history = process_failure_with_history(
            make_event(),
            make_context(),
            RecoveryMode.AUTO,
        )

    execution_gate.assert_called_once()
    assert state.status == RecoveryStatus.HOLD
    assert "Execution blocked" in state.reason
    assert history[-1].status == RecoveryStatus.HOLD


def test_real_readiness_gate_blocks_without_execution():
    with patch(
        "app.core.orchestrator.evaluate_auto_execution",
    ) as execution_gate:
        state, history = process_failure_with_history(
            make_event(),
            make_context(),
            RecoveryMode.AUTO,
        )

    execution_gate.assert_not_called()
    assert state.status == RecoveryStatus.HOLD
    assert history[-1].status == RecoveryStatus.HOLD


def test_recovery_unavailable_stays_hold():
    event = make_event().model_copy(
        update={"failure_type": FailureType.RECOVERY_UNAVAILABLE}
    )

    with patch(
        "app.core.orchestrator.evaluate_auto_execution",
    ) as execution_gate:
        state, history = process_failure_with_history(
            event,
            make_context(),
            RecoveryMode.AUTO,
        )

    execution_gate.assert_not_called()
    assert state.status == RecoveryStatus.HOLD
    assert history[-1].status == RecoveryStatus.HOLD
