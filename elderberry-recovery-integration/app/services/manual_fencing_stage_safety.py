"""Manual fencing safety validation for recovery stages."""

from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)

from app.services.manual_fencing_predecessor import (
    load_manual_fencing_predecessor,
)

from app.services.manual_fencing_live_validation import (
    assess_live_manual_fencing,
)


def validate_manual_stage_safety(
    *,
    connection,
    process_lock,
    request,
    evidence,
):
    if type(evidence) is not ManualFencingJournalEvidence:
        raise PermissionError(
            "INVALID_MANUAL_FENCING_EVIDENCE"
        )

    process_lock.assert_owned()

    operation = evidence.operation

    context = {
        "connection": connection,
        "process_lock": process_lock,
        "request": request,
        "attempt_id": operation.attempt_id,
        "lock_acquired_at": operation.lock_acquired_at,
    }

    persisted = load_manual_fencing_predecessor(
        **context
    )

    if persisted != evidence:
        raise PermissionError(
            "MANUAL_STAGE_EVIDENCE_MISMATCH"
        )

    assessment = assess_live_manual_fencing(
        **context
    )

    if (
        assessment.accepted is not True
        or assessment.independently_verified is not False
        or assessment.execution_authorized is not False
    ):
        raise PermissionError(
            "MANUAL_STAGE_LIVE_FENCING_UNCONFIRMED"
        )

    if load_manual_fencing_predecessor(
        **context
    ) != persisted:
        raise PermissionError(
            "MANUAL_STAGE_EVIDENCE_CHANGED"
        )

    process_lock.assert_owned()

    return assessment
