from collections.abc import Callable

from app.core.orchestrator import process_failure_with_history
from app.core.policy import evaluate_policy
from app.core.safety import SafetyContext
from app.models.events import FailureEvent, FailureType
from app.models.readiness import ReadinessStatus, StandbyReadinessResult
from app.models.recovery import RecoveryMode, RecoveryState


ReadinessProvider = Callable[[], StandbyReadinessResult]


def evaluate_recovery_event(
    event: FailureEvent,
    context: SafetyContext,
    mode: RecoveryMode = RecoveryMode.AUTO,
    readiness_provider: ReadinessProvider | None = None,
) -> tuple[RecoveryState, list[RecoveryState]]:
    """Evaluate recovery safely without executing infrastructure changes."""

    readiness = None

    policy = evaluate_policy(
        failure_type=event.failure_type,
        context=context,
        mode=mode,
    )

    if (
        event.failure_type == FailureType.SITE_OUTAGE
        and policy.allowed
        and readiness_provider is not None
    ):
        try:
            collected = readiness_provider()

            if not isinstance(collected, StandbyReadinessResult):
                raise ValueError("Invalid standby readiness result")

            if collected.ready != (
                collected.status == ReadinessStatus.READY
            ):
                raise ValueError("Inconsistent standby readiness result")

            readiness = collected

        except Exception:
            readiness = StandbyReadinessResult(
                status=ReadinessStatus.UNKNOWN,
                ready=False,
                reasons=["Standby readiness collection failed"],
            )

    return process_failure_with_history(
        event=event,
        context=context,
        mode=mode,
        readiness=readiness,
    )
