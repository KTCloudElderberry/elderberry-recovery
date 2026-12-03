from app.models.recovery import RecoveryState, RecoveryStatus


ALLOWED_TRANSITIONS = {
    RecoveryStatus.DETECTED: {
        RecoveryStatus.VALIDATING,
        RecoveryStatus.HOLD,
    },
    RecoveryStatus.VALIDATING: {
        RecoveryStatus.RECOVERING,
        RecoveryStatus.WAITING_APPROVAL,
        RecoveryStatus.HOLD,
        RecoveryStatus.FAILED,
    },
    RecoveryStatus.WAITING_APPROVAL: {
        RecoveryStatus.RECOVERING,
        RecoveryStatus.HOLD,
    },
    RecoveryStatus.RECOVERING: {
        RecoveryStatus.VERIFYING,
        RecoveryStatus.HOLD,
        RecoveryStatus.FAILED,
    },
    RecoveryStatus.VERIFYING: {
        RecoveryStatus.COMPLETED,
        RecoveryStatus.HOLD,
        RecoveryStatus.FAILED,
    },
    RecoveryStatus.COMPLETED: set(),
    RecoveryStatus.HOLD: set(),
    RecoveryStatus.FAILED: set(),
}


def transition(
    state: RecoveryState,
    new_status: RecoveryStatus,
    reason: str = "",
) -> RecoveryState:
    allowed = ALLOWED_TRANSITIONS[state.status]

    if new_status not in allowed:
        raise ValueError(
            f"Invalid transition: {state.status.value} -> {new_status.value}"
        )

    return state.model_copy(
        update={
            "status": new_status,
            "reason": reason,
        }
    )
