"""Restore the durable stage context without execution authority."""

from dataclasses import dataclass

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)
from app.services.recovery_execution_journal import (
    RecoveryExecutionJournalService,
    build_journal_operation,
)
from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)
from app.models.recovery_execution_journal import (
    JournalEntry,
)


@dataclass(frozen=True)
class RestoredRuntimeContext:
    request: object
    entry: JournalEntry
    stage_service: RecoveryStageExecutionService

    dispatch_authorized: bool = False
    promotion_authorized: bool = False
    retry_authorized: bool = False
    lock_release_authorized: bool = False


def restore_runtime_context(
    *,
    connection,
    process_lock,
    entry,
):
    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError(
            "Runtime restoration requires idle connection"
        )

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise RuntimeError(
            "Foreign keys required"
        )

    if type(entry) is not JournalEntry:
        raise RuntimeError(
            "Invalid runtime journal entry"
        )

    operation = entry.operation

    repository = RecoveryExecutionJournalRepository(
        connection=connection,
    )

    journal = RecoveryExecutionJournalService(
        repository=repository,
    )

    if repository.get_latest(
        operation.operation_id
    ) != entry:
        raise RuntimeError(
            "Runtime journal revision changed"
        )

    request = journal.restore_request(
        operation_id=operation.operation_id,
    )

    rebuilt = build_journal_operation(
        request=request,
        attempt_id=operation.attempt_id,
        lock_acquired_at=operation.lock_acquired_at,
    )

    if rebuilt != operation:
        raise RuntimeError(
            "Runtime operation identity mismatch"
        )

    stage_service = RecoveryStageExecutionService(
        connection=connection,
        process_lock=process_lock,
        attempt_id=operation.attempt_id,
        lock_acquired_at=operation.lock_acquired_at,
    )

    if stage_service._operation(request) != operation:
        raise RuntimeError(
            "Runtime stage operation mismatch"
        )

    history = stage_service._history(
        operation,
        include_current=True,
    )

    if not history or history[-1] != entry:
        raise RuntimeError(
            "Runtime stage history mismatch"
        )

    stage_service._assert_active(
        operation,
        history,
    )

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError(
            "Unexpected runtime transaction"
        )

    if repository.get_latest(
        operation.operation_id
    ) != entry:
        raise RuntimeError(
            "Runtime journal revision changed"
        )

    return RestoredRuntimeContext(
        request=request,
        entry=entry,
        stage_service=stage_service,
    )
