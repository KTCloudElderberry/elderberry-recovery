"""Fail-closed tests for AUTO execution preparation."""

import pytest
from pydantic import ValidationError

from app.core.auto_execution_gate import (
    AutoExecutionDecision,
    AutoExecutionStatus,
    evaluate_auto_execution,
)
from app.core.auto_safety_gate import (
    AutoSafetyDecision,
    AutoSafetyStatus,
)


def make_assessment(status):
    return AutoSafetyDecision(
        status=status,
        reason="Test assessment",
    )


def test_missing_assessment_blocked():
    result = evaluate_auto_execution(None)
    assert result.status == AutoExecutionStatus.BLOCKED


@pytest.mark.parametrize("invalid", [
    "ELIGIBLE",
    True,
    {},
    123,
])
def test_invalid_assessment_blocked(invalid):
    result = evaluate_auto_execution(invalid)
    assert result.status == AutoExecutionStatus.BLOCKED


def test_blocked_assessment_stays_blocked():
    result = evaluate_auto_execution(
        make_assessment(AutoSafetyStatus.BLOCKED)
    )
    assert result.status == AutoExecutionStatus.BLOCKED


def test_eligible_assessment_still_blocked():
    result = evaluate_auto_execution(
        make_assessment(AutoSafetyStatus.ELIGIBLE)
    )
    assert result.status == AutoExecutionStatus.BLOCKED
    assert "not implemented" in result.reason


def test_execution_decision_rejects_extra_authorization():
    with pytest.raises(ValidationError):
        AutoExecutionDecision(
            status=AutoExecutionStatus.BLOCKED,
            reason="Test",
            authorized=True,
        )


def test_execution_gate_has_no_execution_callback():
    result = evaluate_auto_execution(
        make_assessment(AutoSafetyStatus.ELIGIBLE)
    )
    assert not hasattr(result, "execute")
    assert not hasattr(result, "authorized")


def test_execution_gate_does_not_expose_ready_result():
    for status in AutoSafetyStatus:
        result = evaluate_auto_execution(
            make_assessment(status)
        )
        assert result.status != AutoExecutionStatus.READY
