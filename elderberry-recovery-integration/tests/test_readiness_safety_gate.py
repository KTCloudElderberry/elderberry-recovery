import pytest

from app.core.readiness_safety_gate import evaluate_readiness_gate
from app.models.readiness import (
    ReadinessStatus,
    StandbyReadinessResult,
)
from app.models.recovery import RecoveryStatus


@pytest.mark.parametrize(
    "status, ready",
    [
        (ReadinessStatus.READY, True),
        (ReadinessStatus.NOT_READY, False),
        (ReadinessStatus.UNKNOWN, False),
    ],
)
def test_readiness_gate_always_holds(status, ready):
    readiness = StandbyReadinessResult(
        status=status,
        ready=ready,
        reasons=[],
    )

    decision = evaluate_readiness_gate(readiness)

    assert decision.allowed is False
    assert decision.next_status == RecoveryStatus.HOLD
    assert decision.reason


def test_mock_ready_cannot_authorize_recovery():
    readiness = StandbyReadinessResult(
        status=ReadinessStatus.READY,
        ready=True,
        reasons=[],
    )

    decision = evaluate_readiness_gate(readiness)

    assert decision.allowed is False
    assert decision.next_status != RecoveryStatus.RECOVERING
    assert "not verified" in decision.reason
