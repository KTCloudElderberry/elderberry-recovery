from app.core.state_machine import transition
from app.models.approval import ApprovalAction, ApprovalRequest
from app.models.recovery import RecoveryState, RecoveryStatus


def process_approval(
    state: RecoveryState,
    request: ApprovalRequest,
) -> RecoveryState:
    if state.status != RecoveryStatus.WAITING_APPROVAL:
        raise ValueError(
            f"Approval not allowed in status: {state.status.value}"
        )

    if request.action == ApprovalAction.APPROVE:
        next_status = RecoveryStatus.RECOVERING
    elif request.action == ApprovalAction.REJECT:
        next_status = RecoveryStatus.HOLD
    else:
        raise ValueError("Unsupported approval action")

    reason = (
        f"{request.action.value} by {request.approved_by}: "
        f"{request.reason}"
    )

    return transition(
        state,
        next_status,
        reason=reason,
    )
