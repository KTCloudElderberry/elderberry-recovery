"""Load durable manual fencing predecessor metadata."""

from app.db.manual_fencing_journal_repository import (
    ManualFencingJournalRepository,
)

from app.services.recovery_predecessor_evidence import (
    validate_manual_fencing_predecessor,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
)


def load_manual_fencing_predecessor(
    *,
    connection,
    process_lock,
    request,
    attempt_id,
    lock_acquired_at,
):
    process_lock.assert_owned()

    operation = build_journal_operation(
        request=request,
        attempt_id=attempt_id,
        lock_acquired_at=lock_acquired_at,
    )

    if not operation.predecessor_operation_ids:
        raise PermissionError(
            "Manual fencing predecessor required"
        )

    repository = ManualFencingJournalRepository(
        connection=connection,
        process_lock=process_lock,
    )

    evidence = repository.load(
        operation.predecessor_operation_ids[0]
    )

    repository._assert_active_binding(evidence)

    validated = validate_manual_fencing_predecessor(
        request=request,
        attempt_id=attempt_id,
        lock_acquired_at=lock_acquired_at,
        evidence=evidence,
    )

    if repository.load(
        evidence.operation.operation_id
    ) != validated:
        raise PermissionError(
            "Manual fencing predecessor changed"
        )

    repository._assert_active_binding(validated)

    process_lock.assert_owned()

    return validated
