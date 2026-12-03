"""Common metadata operations for automatic recovery stages.

This service is deliberately non-dispatching.

The caller must retain exclusive process ownership and
complete startup reconciliation before beginning an attempt.

Intent records and context checks are not execution authority.
Stage-specific safety gates and backend integration are separate.
"""

from datetime import datetime, timedelta, timezone
import sqlite3

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.db.recovery_orchestration_repository import (
    RecoveryOrchestrationRepository,
)

from app.models.recovery import (
    RecoveryState,
    RecoveryStatus,
)

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalOperation,
    JournalStatus,
    RecoveryExecutionStage,
    STAGE_ORDER,
)

from app.services.recovery_execution_journal import (
    RecoveryExecutionJournalService,
    StageRequest,
    build_journal_operation,
)



from app.services.recovery_stage_safety import (
    MAX_STAGE_SAFETY_AGE,
    RecoveryStageSafetyService,
    StageSafetyAssessment,
)

from app.services.recovery_predecessor_evidence import (
    PredecessorEvidence,
    validate_predecessor_evidence,
)

MAX_STAGE_REQUEST_AGE = timedelta(seconds=30)


class StageExecutionError(RuntimeError):
    """A common stage operation was rejected."""


class StageInterruptionError(StageExecutionError):
    """Interruption persistence requires reconciliation."""


_STAGE_STATES = {
    RecoveryExecutionStage.PRIMARY_FENCING:
        RecoveryStatus.VALIDATING,
    RecoveryExecutionStage.CNPG_PROMOTION:
        RecoveryStatus.RECOVERING,
    RecoveryExecutionStage.POSTGRES_WRITE:
        RecoveryStatus.RECOVERING,
    RecoveryExecutionStage.CLOUDFLARE_DNS:
        RecoveryStatus.RECOVERING,
    RecoveryExecutionStage.EXTERNAL_SERVICE:
        RecoveryStatus.VERIFYING,
}


class RecoveryStageExecutionService:
    """Shared metadata and interruption handling for mutation stages."""

    def __init__(
        self,
        *,
        connection: sqlite3.Connection,
        process_lock: RecoveryProcessLock,
        attempt_id: str,
        lock_acquired_at: datetime,
    ):
        if not isinstance(connection, sqlite3.Connection):
            raise StageExecutionError(
                "Invalid database connection"
            )

        if type(process_lock) is not RecoveryProcessLock:
            raise StageExecutionError(
                "Invalid process lock"
            )

        if (
            type(attempt_id) is not str
            or not 1 <= len(attempt_id) <= 128
            or attempt_id.strip() != attempt_id
            or any(
                ord(char) < 32 or ord(char) == 127
                for char in attempt_id
            )
        ):
            raise StageExecutionError(
                "Invalid attempt identity"
            )

        if (
            not isinstance(lock_acquired_at, datetime)
            or lock_acquired_at.tzinfo is None
            or lock_acquired_at.utcoffset() is None
            or lock_acquired_at > datetime.now(timezone.utc)
        ):
            raise StageExecutionError(
                "Invalid lock generation"
            )

        process_lock.assert_owned()

        self._connection = connection
        self._process_lock = process_lock
        self._attempt_id = attempt_id
        self._lock_acquired_at = lock_acquired_at

        self._repository = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        self._journal = RecoveryExecutionJournalService(
            repository=self._repository,
        )

        self._states = RecoveryOrchestrationRepository(
            connection=connection,
            process_lock=process_lock,
        )

    def _operation(
        self,
        request: StageRequest,
    ) -> JournalOperation:
        self._process_lock.assert_owned()

        operation = build_journal_operation(
            request=request,
            attempt_id=self._attempt_id,
            lock_acquired_at=self._lock_acquired_at,
        )

        if operation.stage not in _STAGE_STATES:
            raise StageExecutionError(
                "Unsupported recovery stage"
            )

        return operation

    def _values(self, request: StageRequest) -> dict:
        return {
            "request": request,
            "attempt_id": self._attempt_id,
            "lock_acquired_at": self._lock_acquired_at,
        }

    def _assert_fresh(
        self,
        operation: JournalOperation,
    ) -> None:
        age = (
            datetime.now(timezone.utc)
            - operation.requested_at
        )

        if not timedelta(0) <= age <= MAX_STAGE_REQUEST_AGE:
            raise StageExecutionError(
                "Stage request is stale or future-dated"
            )

    def _check_connection(self) -> None:
        self._process_lock.assert_owned()

        connection = self._connection

        if connection.in_transaction:
            raise StageExecutionError(
                "Existing database transaction"
            )

        foreign_keys = connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()

        if foreign_keys is None or foreign_keys[0] != 1:
            raise StageExecutionError(
                "Foreign keys must be enabled"
            )

        temporary = connection.execute(
            """
            SELECT name
            FROM sqlite_temp_master
            WHERE type IN ('table', 'view', 'trigger')
            LIMIT 1
            """
        ).fetchone()

        if temporary is not None:
            raise StageExecutionError(
                "Temporary database objects are not allowed"
            )

    def _assert_active(
        self,
        operation: JournalOperation,
        history: tuple[JournalEntry, ...],
    ) -> None:
        """Confirm active context and unchanged journal revisions."""

        self._check_connection()

        expected_state = _STAGE_STATES[operation.stage]

        expected_revisions = {
            entry.operation.operation_id: entry.revision
            for entry in history
        }

        if len(expected_revisions) != len(history):
            raise StageExecutionError(
                "Duplicate journal operation"
            )

        connection = self._connection
        connection.execute("BEGIN")

        try:
            rows = connection.execute(
                """
                SELECT e.incident_id,
                       e.incident_status,
                       e.failure_type,
                       e.status,
                       l.acquired_at
                FROM main.recovery_events AS e
                JOIN main.recovery_execution_locks AS l
                  ON l.event_id = e.event_id
                WHERE e.event_id = ?
                  AND l.lock_name = 'GLOBAL_RECOVERY'
                LIMIT 2
                """,
                (operation.event_id,),
            ).fetchall()

            if len(rows) != 1:
                raise StageExecutionError(
                    "Recovery lock is unavailable"
                )

            row = rows[0]

            if (
                row[0] != operation.incident_id
                or row[1] != "OPEN"
                or row[2] != "SITE_OUTAGE"
                or row[3] != expected_state.value
                or datetime.fromisoformat(row[4])
                    != operation.lock_acquired_at
            ):
                raise StageExecutionError(
                    "Active recovery context changed"
                )

            revisions = connection.execute(
                """
                SELECT o.operation_id, MAX(j.revision)
                FROM main.recovery_execution_operations AS o
                LEFT JOIN main.recovery_execution_journal AS j
                  ON j.operation_id = o.operation_id
                WHERE o.event_id = ?
                  AND o.lock_acquired_at = ?
                GROUP BY o.operation_id
                LIMIT 6
                """,
                (operation.event_id, row[4]),
            ).fetchall()

            actual_revisions = {
                item[0]: item[1]
                for item in revisions
            }

            if actual_revisions != expected_revisions:
                raise StageExecutionError(
                    "Journal history changed"
                )

            self._process_lock.assert_owned()
            connection.commit()

        except BaseException:
            connection.rollback()
            raise

    def _history(
        self,
        operation: JournalOperation,
        *,
        include_current: bool,
    ) -> tuple[JournalEntry, ...]:
        history = self._repository.list_locked_operations()

        index = STAGE_ORDER.index(operation.stage)

        expected_count = index + int(include_current)

        if len(history) != expected_count:
            raise StageExecutionError(
                "Unexpected stage history length"
            )

        if any(
            entry.operation.event_id != operation.event_id
            or entry.operation.incident_id != operation.incident_id
            or entry.operation.attempt_id != operation.attempt_id
            or entry.operation.lock_acquired_at
                != operation.lock_acquired_at
            for entry in history
        ):
            raise StageExecutionError(
                "Journal attempt context mismatch"
            )

        predecessors = history[:index]

        if tuple(
            entry.operation.operation_id
            for entry in predecessors
        ) != operation.predecessor_operation_ids:
            raise StageExecutionError(
                "Predecessor identity mismatch"
            )

        from app.services.recovery_predecessor_status import (
            is_manual_fencing_entry,
            load_completed_predecessor,
        )

        for position, entry in enumerate(predecessors):
            if entry.status is JournalStatus.VERIFIED:
                continue

            if position != 0 or not is_manual_fencing_entry(entry):
                raise StageExecutionError(
                    "Unverified predecessor"
                )

            try:
                load_completed_predecessor(
                    connection=self._connection,
                    process_lock=self._process_lock,
                    entry=entry,
                )

                self._process_lock.assert_owned()

            except Exception as error:
                raise StageExecutionError(
                    "Durable manual fencing predecessor required"
                ) from error

        if include_current and history[-1].operation != operation:
            raise StageExecutionError(
                "Current operation identity mismatch"
            )

        return history

    def record_intent(
        self,
        *,
        request: StageRequest,
    ) -> JournalEntry:
        """Persist fresh intent metadata without dispatching."""

        operation = self._operation(request)

        self._assert_fresh(operation)

        history = self._history(
            operation,
            include_current=False,
        )

        self._assert_active(operation, history)
        self._assert_fresh(operation)

        self._process_lock.assert_owned()

        entry = self._journal.record_intent(
            **self._values(request)
        )

        if (
            type(entry) is not JournalEntry
            or entry.operation != operation
            or entry.status is not JournalStatus.INTENT_RECORDED
            or entry.revision != 0
        ):
            raise StageExecutionError(
                "Unexpected persisted intent"
            )

        self._process_lock.assert_owned()

        return entry


    def assess_intent_safety(
        self,
        *,
        request: StageRequest,
        safety_service: RecoveryStageSafetyService,
        evidence: tuple[PredecessorEvidence, ...] = (),
    ) -> StageSafetyAssessment:
        """Assess an existing intent without consuming eligibility.

        The assessment is metadata only. It cannot dispatch an
        operation, record DISPATCHING or grant execution authority.
        """

        self._process_lock.assert_owned()

        if type(safety_service) is not RecoveryStageSafetyService:
            raise StageExecutionError(
                "Invalid stage safety service"
            )

        if (
            safety_service._connection is not self._connection
            or safety_service._process_lock is not self._process_lock
            or safety_service._lock_acquired_at
                != self._lock_acquired_at
        ):
            raise StageExecutionError(
                "Safety service execution context mismatch"
            )

        operation = self._operation(request)

        self._assert_fresh(operation)

        history = self._history(
            operation,
            include_current=True,
        )

        intent = history[-1]

        if (
            intent.status is not JournalStatus.INTENT_RECORDED
            or intent.revision != 0
        ):
            raise StageExecutionError(
                "Fresh intent required for safety assessment"
            )

        self._assert_active(operation, history)

        started_at = datetime.now(timezone.utc)

        if not (
            operation.requested_at
            <= intent.recorded_at
            <= started_at
        ):
            raise StageExecutionError(
                "Invalid intent chronology"
            )

        if not (
            timedelta(0)
            <= started_at - intent.recorded_at
            <= MAX_STAGE_REQUEST_AGE
        ):
            raise StageExecutionError(
                "Intent marker expired"
            )

        validated = validate_predecessor_evidence(
            request=request,
            attempt_id=self._attempt_id,
            lock_acquired_at=self._lock_acquired_at,
            predecessors=history[:-1],
            evidence=evidence,
        )


        from app.db.recovery_stage_evidence_repository import (
            RecoveryStageEvidenceRepository,
        )

        durable_repository = RecoveryStageEvidenceRepository(
            connection=self._connection,
            process_lock=self._process_lock,
        )

        validated = durable_repository.assert_durable_predecessors(
            predecessors=history[:-1],
            evidence=validated,
        )


        prefixes = (
            "fencing",
            "promotion",
            "write",
            "dns",
        )

        if len(validated) > len(prefixes):
            raise StageExecutionError(
                "Unsupported predecessor evidence count"
            )

        safety_values = {}

        from app.models.manual_fencing_journal import (
            ManualFencingJournalEvidence,
        )

        for prefix, item in zip(prefixes, validated):
            if type(item) is ManualFencingJournalEvidence:
                if prefix != "fencing":
                    raise StageExecutionError(
                        "Unexpected manual fencing evidence position"
                    )

                safety_values["manual_fencing_evidence"] = item
                continue

            safety_values[prefix + "_execution"] = (
                item.execution
            )
            safety_values[prefix + "_observation"] = (
                item.observation
            )

        self._assert_fresh(operation)
        self._process_lock.assert_owned()

        assessment = safety_service.assess(
            request=request,
            **safety_values,
        )

        if type(assessment) is not StageSafetyAssessment:
            raise StageExecutionError(
                "Invalid common safety assessment"
            )

        if assessment.execution_authorized is not False:
            raise StageExecutionError(
                "Unexpected execution authority"
            )

        assessed_operation = self._operation(
            assessment.request
        )

        if assessed_operation != operation:
            raise StageExecutionError(
                "Safety assessment operation mismatch"
            )

        confirmed = self._history(
            operation,
            include_current=True,
        )

        if confirmed != history:
            raise StageExecutionError(
                "Journal changed during safety assessment"
            )

        self._assert_active(operation, confirmed)


        durable_repository.assert_durable_predecessors(
            predecessors=confirmed[:-1],
            evidence=validated,
        )


        current = datetime.now(timezone.utc)

        if not (
            started_at
            <= assessment.checked_at
            <= current
        ):
            raise StageExecutionError(
                "Invalid safety assessment chronology"
            )

        if not (
            timedelta(0)
            <= current - assessment.checked_at
            <= MAX_STAGE_SAFETY_AGE
        ):
            raise StageExecutionError(
                "Safety assessment expired"
            )

        if not (
            timedelta(0)
            <= current - started_at
            <= MAX_STAGE_SAFETY_AGE
        ):
            raise StageExecutionError(
                "Common safety assessment exceeded time limit"
            )

        result_time = getattr(
            assessment.result,
            "checked_at",
            assessment.checked_at,
        )

        if (
            not isinstance(result_time, datetime)
            or result_time.tzinfo is None
            or result_time.utcoffset() is None
            or not (
                started_at
                <= result_time
                <= assessment.checked_at
            )
            or not (
                timedelta(0)
                <= current - result_time
                <= MAX_STAGE_SAFETY_AGE
            )
        ):
            raise StageExecutionError(
                "Underlying safety result expired or invalid"
            )

        if self._operation(request) != operation:
            raise StageExecutionError(
                "Request changed during safety assessment"
            )

        self._assert_fresh(operation)
        self._process_lock.assert_owned()

        return assessment


    def prepare_mutation_dispatch(
        self,
        *,
        request: StageRequest,
        safety_service: RecoveryStageSafetyService,
        authorization,
        evidence: tuple[PredecessorEvidence, ...] = (),
    ):
        """Assess safety and persist single-use dispatch eligibility.

        This method does not invoke a backend. The caller must
        enforce the execution boundary immediately before dispatch.
        """
        from app.core.recovery_execution_authorization import (
            RecoveryExecutionAuthorization,
        )

        operation = self._operation(request)

        if operation.stage is RecoveryExecutionStage.EXTERNAL_SERVICE:
            raise StageExecutionError(
                "External probes require their own session"
            )

        if type(authorization) is not RecoveryExecutionAuthorization:
            raise StageExecutionError(
                "Invalid mutation authorization"
            )

        if (
            authorization._process_lock is not self._process_lock
            or authorization._repository is not self._repository
            or authorization._attempt_id != self._attempt_id
            or authorization._lock_acquired_at
                != self._lock_acquired_at
        ):
            raise StageExecutionError(
                "Mutation authorization context mismatch"
            )

        assessment = self.assess_intent_safety(
            request=request,
            safety_service=safety_service,
            evidence=evidence,
        )

        history = self._history(
            operation,
            include_current=True,
        )

        if (
            history[-1].status
                is not JournalStatus.INTENT_RECORDED
            or history[-1].revision != 0
        ):
            raise StageExecutionError(
                "Fresh mutation intent required"
            )

        self._assert_active(operation, history)
        self._assert_fresh(operation)

        current = datetime.now(timezone.utc)

        if not (
            timedelta(0)
            <= current - assessment.checked_at
            <= MAX_STAGE_SAFETY_AGE
        ):
            raise StageExecutionError(
                "Mutation safety assessment expired"
            )

        result = assessment.result

        if getattr(
            getattr(result, "status", None),
            "value",
            None,
        ) != "PASSED":
            raise StageExecutionError(
                "Mutation safety assessment did not pass"
            )

        result_time = getattr(
            result,
            "checked_at",
            assessment.checked_at,
        )

        if not (
            timedelta(0)
            <= current - result_time
            <= MAX_STAGE_SAFETY_AGE
        ):
            raise StageExecutionError(
                "Mutation safety evidence expired"
            )

        self._process_lock.assert_owned()

        dispatch = authorization.consume_dispatch_eligibility(
            request=request,
        )

        self.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        current = datetime.now(timezone.utc)

        if not (
            timedelta(0)
            <= current - assessment.checked_at
            <= MAX_STAGE_SAFETY_AGE
            and timedelta(0)
            <= current - result_time
            <= MAX_STAGE_SAFETY_AGE
        ):
            raise StageExecutionError(
                "Mutation safety expired after dispatch recording"
            )

        self._process_lock.assert_owned()

        return assessment, dispatch


    def execute_prepared_mutation(
        self,
        *,
        request: StageRequest,
        safety_service: RecoveryStageSafetyService,
        authorization,
        evidence: tuple[PredecessorEvidence, ...] = (),
    ):
        """Prepare a mutation without enabling infrastructure access.

        Concrete trusted adapters and result recording must be
        integrated before backend execution can be enabled.
        """
        operation = self._operation(request)

        if operation.stage is RecoveryExecutionStage.EXTERNAL_SERVICE:
            raise StageExecutionError(
                "External probes require their own session"
            )

        raise StageExecutionError(
            "Trusted mutation backend integration is unavailable"
        )

    def assert_dispatch_context(
        self,
        *,
        request: StageRequest,
        dispatch: JournalEntry,
    ) -> None:
        """Check a dispatch snapshot without granting authority.

        This method cannot create or consume dispatch eligibility.
        It is not a substitute for the authorization module.
        """

        operation = self._operation(request)

        self._assert_fresh(operation)

        if (
            type(dispatch) is not JournalEntry
            or dispatch.operation != operation
            or dispatch.status is not JournalStatus.DISPATCHING
            or dispatch.revision != 1
        ):
            raise StageExecutionError(
                "Invalid dispatch snapshot"
            )

        history = self._history(
            operation,
            include_current=True,
        )

        if history[-1] != dispatch:
            raise StageExecutionError(
                "Persisted dispatch snapshot changed"
            )

        self._assert_active(operation, history)
        self._assert_fresh(operation)

        age = (
            datetime.now(timezone.utc)
            - dispatch.recorded_at
        )

        if not timedelta(0) <= age <= MAX_STAGE_REQUEST_AGE:
            raise StageExecutionError(
                "Dispatch snapshot expired"
            )

        self._process_lock.assert_owned()

    def interrupt_stage(
        self,
        *,
        request: StageRequest,
        reason: str,
    ) -> RecoveryState:
        """Persist interruption and transition the event to HOLD.

        Never retry a dispatched operation or release its lock.

        The journal and event updates use separate transactions.
        A partial failure must stop orchestration and be reconciled.
        """

        operation = self._operation(request)

        if (
            type(reason) is not str
            or not 1 <= len(reason) <= 1024
            or reason.strip() != reason
            or any(
                ord(char) < 32 or ord(char) == 127
                for char in reason
            )
        ):
            raise StageExecutionError(
                "Invalid interruption reason"
            )

        history = self._history(
            operation,
            include_current=True,
        )

        self._assert_active(operation, history)

        latest = history[-1]

        if latest.status is JournalStatus.VERIFIED:
            raise StageExecutionError(
                "Verified stage cannot be interrupted"
            )

        values = self._values(request)

        try:
            self._process_lock.assert_owned()

            if latest.status in {
                JournalStatus.DISPATCHING,
                JournalStatus.RESULT_RECORDED,
            }:
                latest = self._journal.record_reconcile_required(
                    **values,
                    reason=reason,
                )

            self._process_lock.assert_owned()

            if latest.status in {
                JournalStatus.INTENT_RECORDED,
                JournalStatus.RECONCILE_REQUIRED,
            }:
                latest = self._journal.record_hold(
                    **values,
                    reason=reason,
                )

            if latest.status is not JournalStatus.HOLD:
                raise StageExecutionError(
                    "Journal HOLD was not confirmed"
                )

            confirmed = self._history(
                operation,
                include_current=True,
            )

            if confirmed[-1] != latest:
                raise StageExecutionError(
                    "Interruption history changed"
                )

            self._assert_active(operation, confirmed)

            self._process_lock.assert_owned()

            return self._states.transition_owned(
                event_id=operation.event_id,
                incident_id=operation.incident_id,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                expected_status=_STAGE_STATES[operation.stage],
                new_status=RecoveryStatus.HOLD,
                reason=reason,
            )

        except Exception as error:
            raise StageInterruptionError(
                "Interruption incomplete; stop orchestration "
                "and reconcile without retrying dispatch"
            ) from error
