"""Conservative recovery journal reconciliation.

This service does not establish process ownership.
The caller must prevent concurrent recovery execution
before invoking reconciliation.

Journal reconciliation does not authorize infrastructure
execution, recovery finalization, or lock release.
"""

from datetime import datetime, timezone

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)


class CrashReconciliationError(RuntimeError):
    """Recovery journal reconciliation could not proceed."""


class RecoveryCrashReconciliationService:
    """Inspect and conservatively stop interrupted operations."""

    def __init__(
        self,
        repository: RecoveryExecutionJournalRepository,
    ):
        if not isinstance(
            repository,
            RecoveryExecutionJournalRepository,
        ):
            raise TypeError(
                "Execution journal repository is required"
            )

        self._repository = repository

    def inspect(self) -> tuple[JournalEntry, ...]:
        """Read the current locked recovery journal.

        Empty history does not establish that recovery is safe.
        """

        return self._repository.list_locked_operations()

    def _append_interruption(
        self,
        previous: JournalEntry,
        status: JournalStatus,
        reason: str,
    ) -> JournalEntry:

        now = datetime.now(timezone.utc)

        if now < previous.recorded_at:
            raise CrashReconciliationError(
                "Reconciliation clock moved backwards"
            )

        entry = JournalEntry(
            operation=previous.operation,
            status=status,
            revision=previous.revision + 1,
            recorded_at=now,
            outcome=previous.outcome,
            executor=previous.executor,
            execution_completed_at=(
                previous.execution_completed_at
            ),
            execution_evidence_reference=(
                previous.execution_evidence_reference
            ),
            reason=reason,
        )

        return self._repository.append_entry(
            entry,
            expected_revision=previous.revision,
        )

    def reconcile_interrupted_operation(
        self,
        *,
        expected: JournalEntry,
    ) -> JournalEntry:
        """Stop one interrupted journal operation.

        Requires an externally enforced exclusive recovery
        execution context. Never invoke against a live worker.

        Existing VERIFIED and HOLD records remain unchanged.
        """

        if type(expected) is not JournalEntry:
            raise TypeError(
                "Expected journal entry is required"
            )

        expected = JournalEntry.model_validate(
            expected.model_dump(mode="python")
        )

        entries = self.inspect()

        if not entries:
            raise CrashReconciliationError(
                "Locked recovery history is unavailable"
            )

        previous = entries[-1]

        if previous != expected:
            raise CrashReconciliationError(
                "Latest recovery operation changed"
            )

        if previous.status in {
            JournalStatus.VERIFIED,
            JournalStatus.HOLD,
        }:
            return previous

        if previous.status is JournalStatus.INTENT_RECORDED:
            return self._append_interruption(
                previous,
                JournalStatus.HOLD,
                "Recovery interrupted before dispatch; "
                "automatic execution remains blocked",
            )

        if previous.status in {
            JournalStatus.DISPATCHING,
            JournalStatus.RESULT_RECORDED,
        }:
            previous = self._append_interruption(
                previous,
                JournalStatus.RECONCILE_REQUIRED,
                "Recovery interrupted with uncertain "
                "execution or verification state",
            )

        if previous.status is JournalStatus.RECONCILE_REQUIRED:
            return self._append_interruption(
                previous,
                JournalStatus.HOLD,
                "Interrupted recovery requires safe "
                "infrastructure state reconciliation",
            )

        raise CrashReconciliationError(
            "Unsupported recovery journal state"
        )
