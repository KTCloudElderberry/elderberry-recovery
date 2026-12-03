from app.core.auto_execution_gate import (
    AutoExecutionStatus,
    evaluate_auto_execution,
)
from app.core.auto_safety_gate import (
    AutoSafetyDecision,
    AutoSafetyStatus,
)
from app.core.policy import evaluate_policy
from app.core.readiness_safety_gate import evaluate_readiness_gate
from app.models.readiness import ReadinessStatus, StandbyReadinessResult
from app.core.safety import SafetyContext
from app.core.state_machine import transition
from app.models.events import FailureEvent
from app.models.recovery import RecoveryMode, RecoveryState, RecoveryStatus


def process_failure_with_history(
    event: FailureEvent,
    context: SafetyContext,
    mode: RecoveryMode = RecoveryMode.AUTO,
    readiness: StandbyReadinessResult | None = None,
) -> tuple[RecoveryState, list[RecoveryState]]:
    state = RecoveryState(event_id=str(event.event_id))
    history = [state]

    state = transition(state, RecoveryStatus.VALIDATING)
    history.append(state)

    decision = evaluate_policy(
        failure_type=event.failure_type,
        context=context,
        mode=mode,
    )

    if decision.allowed:
        if readiness is None:
            readiness = StandbyReadinessResult(
                status=ReadinessStatus.UNKNOWN,
                ready=False,
                reasons=["Trusted standby evidence was not supplied"],
            )
        gate = evaluate_readiness_gate(readiness)
        decision = decision.model_copy(
            update={
                "allowed": gate.allowed,
                "next_status": gate.next_status,
                "reason": gate.reason,
            }
        )

    if (
        mode == RecoveryMode.AUTO
        and decision.next_status == RecoveryStatus.RECOVERING
    ):
        assessment = AutoSafetyDecision(
            status=AutoSafetyStatus.BLOCKED,
            reason="Trusted infrastructure evidence is unavailable",
        )
        execution = evaluate_auto_execution(assessment)

        if execution.status != AutoExecutionStatus.READY:
            decision = decision.model_copy(
                update={
                    "allowed": False,
                    "next_status": RecoveryStatus.HOLD,
                    "reason": execution.reason,
                }
            )

    state = transition(
        state,
        decision.next_status,
        reason=decision.reason,
    )
    history.append(state)

    return state, history


def process_failure(
    event: FailureEvent,
    context: SafetyContext,
    mode: RecoveryMode = RecoveryMode.AUTO,
) -> RecoveryState:
    state, _ = process_failure_with_history(event, context, mode)
    return state
