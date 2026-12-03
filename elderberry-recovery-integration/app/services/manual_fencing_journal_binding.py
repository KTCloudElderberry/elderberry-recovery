"""Bind manual fencing context to journal identity.

This module does not fabricate AWS submission receipts
or grant recovery execution authority.
"""

from datetime import datetime

from app.models.recovery_execution_journal import (
    JournalOperation,
    RecoveryExecutionStage,
)

from app.services.persistent_fencing_context import (
    FencingContext,
    load_fencing_context,
)


def validate_manual_fencing_journal_binding(
    *,
    context,
    operation,
    observed_operation_id,
):
    if type(context) is not FencingContext:
        raise ValueError("Invalid fencing context")

    if type(operation) is not JournalOperation:
        raise ValueError("Invalid journal operation")

    operation = JournalOperation.model_validate(
        operation.model_dump()
    )

    if operation.stage is not (
        RecoveryExecutionStage.PRIMARY_FENCING
    ):
        raise PermissionError("Invalid fencing stage")

    if operation.event_id != context.event_id:
        raise PermissionError("Event identity mismatch")

    if operation.incident_id != context.incident_id:
        raise PermissionError("Incident identity mismatch")

    acquired_at = datetime.fromisoformat(
        context.lock_acquired_at
    )

    if acquired_at != operation.lock_acquired_at:
        raise PermissionError("Lock generation mismatch")

    if observed_operation_id != operation.operation_id:
        raise PermissionError("Operation identity mismatch")

    return {
        "event_id": operation.event_id,
        "incident_id": operation.incident_id,
        "attempt_id": operation.attempt_id,
        "operation_id": operation.operation_id,
        "baseline_id": context.baseline_id,
        "lock_acquired_at": context.lock_acquired_at,
        "status": "HOLD",
        "execution_authorized": False,
        "promotion_authorized": False,
    }


def load_manual_fencing_journal_binding(
    *,
    connection,
    process_lock,
    event_id,
    incident_id,
    operation_id,
):
    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )

    context = load_fencing_context(
        connection=connection,
        process_lock=process_lock,
        event_id=event_id,
        incident_id=incident_id,
    )

    repository = RecoveryExecutionJournalRepository(
        connection=connection
    )

    latest = repository.get_latest(operation_id)

    if latest is None:
        raise PermissionError("Journal operation unavailable")

    result = validate_manual_fencing_journal_binding(
        context=context,
        operation=latest.operation,
        observed_operation_id=operation_id,
    )

    if load_fencing_context(
        connection=connection,
        process_lock=process_lock,
        event_id=event_id,
        incident_id=incident_id,
    ) != context:
        raise PermissionError("Recovery context changed")

    if repository.get_latest(operation_id) != latest:
        raise PermissionError("Journal history changed")

    process_lock.assert_owned()

    return result
