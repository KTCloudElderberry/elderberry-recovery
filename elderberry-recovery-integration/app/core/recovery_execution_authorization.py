"""Internal execution eligibility checks.

This module does not dispatch infrastructure requests.

The caller must retain exclusive process ownership throughout
the recovery attempt and must independently enforce stage
safety assessments before dispatch.

A successful check is not a standalone execution authority.
"""

from datetime import datetime, timedelta, timezone
from threading import Lock

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)
from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)
from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    RecoveryExecutionStage,
    STAGE_ORDER,
)
from app.services.recovery_execution_journal import (
    StageRequest,
    RecoveryExecutionJournalService,
    build_journal_operation,
)


MAX_AUTHORIZATION_AGE = timedelta(seconds=30)


class ExecutionAuthorizationError(RuntimeError):
    """Execution eligibility could not be established."""


class RecoveryExecutionAuthorization:
    """Single-use eligibility with durable dispatch recording.

    Existing dispatch markers cannot be consumed again.

    The orchestrator must retain exclusive process ownership
    and enforce independent safety checks before this method
    and immediately before any external dispatch.

    This is not a distributed authorization mechanism.
    """

    def __init__(
        self,
        *,
        process_lock: RecoveryProcessLock,
        repository: RecoveryExecutionJournalRepository,
        attempt_id: str,
        lock_acquired_at: datetime,
    ):
        if type(process_lock) is not RecoveryProcessLock:
            raise ExecutionAuthorizationError(
                "Invalid process lock"
            )

        if type(repository) is not (
            RecoveryExecutionJournalRepository
        ):
            raise ExecutionAuthorizationError(
                "Invalid journal repository"
            )

        if (
            type(attempt_id) is not str
            or not attempt_id
            or len(attempt_id) > 128
            or attempt_id.strip() != attempt_id
            or any(
                ord(char) < 32 or ord(char) == 127
                for char in attempt_id
            )
        ):
            raise ExecutionAuthorizationError(
                "Invalid recovery attempt identifier"
            )

        if (
            not isinstance(lock_acquired_at, datetime)
            or lock_acquired_at.tzinfo is None
            or lock_acquired_at.utcoffset() is None
        ):
            raise ExecutionAuthorizationError(
                "Invalid recovery lock timestamp"
            )

        if lock_acquired_at > datetime.now(timezone.utc):
            raise ExecutionAuthorizationError(
                "Recovery lock timestamp is in the future"
            )

        process_lock.assert_owned()

        self._process_lock = process_lock
        self._repository = repository
        self._attempt_id = attempt_id
        self._lock_acquired_at = lock_acquired_at
        self._consumed = set()
        self._mutex = Lock()

    def consume_dispatch_eligibility(
        self,
        *,
        request: StageRequest,
    ) -> JournalEntry:
        """Record and consume a new dispatch eligibility check.

        A previously persisted dispatch marker is never reusable.

        Only the four mutation stages are supported here.
        External service probes require a separate bounded
        repeated-observation contract.

        A successful return does not itself authorize an
        infrastructure request.
        """

        with self._mutex:
            self._process_lock.assert_owned()

            operation = build_journal_operation(
                request=request,
                attempt_id=self._attempt_id,
                lock_acquired_at=self._lock_acquired_at,
            )

            if operation.stage is (
                RecoveryExecutionStage.EXTERNAL_SERVICE
            ):
                raise ExecutionAuthorizationError(
                    "External probes require separate eligibility"
                )

            if operation.operation_id in self._consumed:
                raise ExecutionAuthorizationError(
                    "Dispatch eligibility already consumed"
                )

            history = (
                self._repository.list_locked_operations()
            )

            if not history:
                raise ExecutionAuthorizationError(
                    "Locked operation history is unavailable"
                )

            latest = history[-1]

            if latest.operation != operation:
                raise ExecutionAuthorizationError(
                    "Dispatch operation identity mismatch"
                )

            if (
                latest.status is not JournalStatus.INTENT_RECORDED
                or latest.revision != 0
            ):
                raise ExecutionAuthorizationError(
                    "Fresh intent required; existing dispatch "
                    "markers cannot be reused"
                )

            stage_index = STAGE_ORDER.index(operation.stage)

            if len(history) != stage_index + 1:
                raise ExecutionAuthorizationError(
                    "Invalid recovery stage sequence"
                )

            predecessors = history[:-1]

            from app.services.recovery_predecessor_status import (
                is_manual_fencing_entry,
                load_completed_predecessor,
            )

            for position, entry in enumerate(predecessors):
                if entry.status is JournalStatus.VERIFIED:
                    continue

                if position != 0 or not is_manual_fencing_entry(entry):
                    raise ExecutionAuthorizationError(
                        "Predecessor verification is incomplete"
                    )

                try:
                    load_completed_predecessor(
                        connection=self._repository._connection,
                        process_lock=self._process_lock,
                        entry=entry,
                    )

                    self._process_lock.assert_owned()

                except Exception as error:
                    raise ExecutionAuthorizationError(
                        "Durable manual fencing predecessor required"
                    ) from error

            if tuple(
                entry.operation.operation_id
                for entry in predecessors
            ) != operation.predecessor_operation_ids:
                raise ExecutionAuthorizationError(
                    "Predecessor operation identity mismatch"
                )

            if any(
                entry.operation.attempt_id != self._attempt_id
                or entry.operation.event_id != operation.event_id
                or entry.operation.incident_id != (
                    operation.incident_id
                )
                or entry.operation.lock_acquired_at != (
                    self._lock_acquired_at
                )
                for entry in history
            ):
                raise ExecutionAuthorizationError(
                    "Recovery attempt context mismatch"
                )

            current = datetime.now(timezone.utc)

            if not (
                timedelta(0)
                <= current - operation.requested_at
                <= MAX_AUTHORIZATION_AGE
            ):
                raise ExecutionAuthorizationError(
                    "Execution request is stale or future-dated"
                )

            if not (
                timedelta(0)
                <= current - latest.recorded_at
                <= MAX_AUTHORIZATION_AGE
            ):
                raise ExecutionAuthorizationError(
                    "Intent marker is stale or future-dated"
                )

            if latest.recorded_at < operation.requested_at:
                raise ExecutionAuthorizationError(
                    "Intent marker predates request"
                )

            self._process_lock.assert_owned()

            journal = RecoveryExecutionJournalService(
                repository=self._repository,
            )

            # The repository validates the active recovery state,
            # predecessor chain and lock generation in the same
            # write transaction as the revision-zero CAS append.
            #
            # Any persistence conflict must propagate. Never
            # recover eligibility from an existing marker.
            dispatch = journal.record_dispatching(
                request=request,
                attempt_id=self._attempt_id,
                lock_acquired_at=self._lock_acquired_at,
            )

            # Once persisted, this operation cannot be retried,
            # even when a later eligibility check fails.
            self._consumed.add(operation.operation_id)

            if (
                type(dispatch) is not JournalEntry
                or dispatch.operation != operation
                or dispatch.status is not JournalStatus.DISPATCHING
                or dispatch.revision != 1
                or dispatch.recorded_at < latest.recorded_at
            ):
                raise ExecutionAuthorizationError(
                    "Unexpected persisted dispatch marker"
                )

            confirmed = (
                self._repository.list_locked_operations()
            )

            if confirmed != (*predecessors, dispatch):
                raise ExecutionAuthorizationError(
                    "Dispatch history changed after persistence"
                )

            current = datetime.now(timezone.utc)

            if not (
                timedelta(0)
                <= current - operation.requested_at
                <= MAX_AUTHORIZATION_AGE
            ):
                raise ExecutionAuthorizationError(
                    "Request expired after dispatch recording"
                )

            if not (
                timedelta(0)
                <= current - dispatch.recorded_at
                <= MAX_AUTHORIZATION_AGE
            ):
                raise ExecutionAuthorizationError(
                    "Persisted dispatch marker is not fresh"
                )

            self._process_lock.assert_owned()

            return dispatch
