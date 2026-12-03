"""Fail-closed classification of undispatched CNPG intents."""

from app.models.recovery_execution_journal import JournalStatus
from app.services.recovery_predecessor_status import (
    is_manual_fencing_entry,
)


def is_reentry_candidate(history):
    """Classify only; never grant execution authority."""

    if not isinstance(history, (tuple, list)):
        return False

    if len(history) != 2:
        return False

    fencing, promotion = history

    if not is_manual_fencing_entry(fencing):
        return False

    if fencing.status is not JournalStatus.MANUAL_ATTESTED:
        return False

    if promotion.status is not JournalStatus.INTENT_RECORDED:
        return False

    if promotion.revision != 0:
        return False

    first = fencing.operation
    second = promotion.operation

    if first.stage.value != "PRIMARY_FENCING":
        return False

    if second.stage.value != "CNPG_PROMOTION":
        return False

    for field in (
        "event_id",
        "incident_id",
        "attempt_id",
        "lock_acquired_at",
    ):
        if getattr(first, field) != getattr(second, field):
            return False

    if second.predecessor_operation_ids != (
        first.operation_id,
    ):
        return False

    return True
