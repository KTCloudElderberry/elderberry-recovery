"""Bound administrator fencing validation for successor stages."""

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)
from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)
from app.services.recovery_execution_journal import (
    restore_journal_request,
    FencingRequest,
)
from app.services.manual_fencing_stage_safety import (
    validate_manual_stage_safety,
)


def validate_downstream_manual_fencing(
    *,
    connection,
    process_lock,
    request,
    evidence,
    lock_acquired_at,
    expected_target_id,
):
    if (
        connection is None
        or process_lock is None
        or type(evidence) is not ManualFencingJournalEvidence
    ):
        raise PermissionError("Manual fencing context unavailable")

    process_lock.assert_owned()

    operation = evidence.operation

    if (
        operation.event_id != request.event_id
        or operation.incident_id != request.incident_id
        or operation.operation_id != request.fencing_operation_id
        or operation.lock_acquired_at != lock_acquired_at
        or evidence.recorded_at > request.requested_at
    ):
        raise PermissionError("Manual fencing identity mismatch")

    journal = RecoveryExecutionJournalRepository(
        connection=connection,
    )

    stored_operation, stored_json = journal.load_durable_request(
        operation_id=operation.operation_id,
    )

    if stored_operation != operation:
        raise PermissionError("Manual fencing operation mismatch")

    original = restore_journal_request(
        operation=stored_operation,
        request_json=stored_json,
    )

    if (
        type(original) is not FencingRequest
        or original.target_id != expected_target_id
    ):
        raise PermissionError("Manual fencing target mismatch")

    assessment = validate_manual_stage_safety(
        connection=connection,
        process_lock=process_lock,
        request=request,
        evidence=evidence,
    )

    if (
        assessment.accepted is not True
        or assessment.independently_verified is not False
        or assessment.execution_authorized is not False
    ):
        raise PermissionError("Manual fencing validation failed")

    process_lock.assert_owned()

    return assessment
