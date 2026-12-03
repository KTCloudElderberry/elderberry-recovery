"""Select reserved automatic recovery work.

Selection is not execution authorization.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
import os
import sqlite3

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)


class AutomaticRecoveryWorkerError(RuntimeError):
    pass


@dataclass(frozen=True)
class AutomaticRecoveryCandidate:
    event_id: str
    incident_id: str
    lock_acquired_at: datetime

    @property
    def dispatch_authorized(self) -> bool:
        return False


@dataclass(frozen=True)
class AutomaticRecoverySelection:
    reason: str
    candidate: AutomaticRecoveryCandidate | None = None

    @property
    def dispatch_authorized(self) -> bool:
        return False

    @property
    def lock_release_authorized(self) -> bool:
        return False


class AutomaticRecoveryWorker:

    def __init__(
        self,
        *,
        connection: sqlite3.Connection,
        process_lock: RecoveryProcessLock,
    ):

        if type(connection) is not sqlite3.Connection:
            raise TypeError("Invalid database connection")

        if type(process_lock) is not RecoveryProcessLock:
            raise TypeError("Invalid process lock")

        self._connection = connection
        self._process_lock = process_lock

    def select(self) -> AutomaticRecoverySelection:

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            return AutomaticRecoverySelection(
                "AUTOMATIC_RECOVERY_DISABLED"
            )

        connection = self._connection

        self._process_lock.assert_owned()

        if connection.in_transaction:
            raise AutomaticRecoveryWorkerError(
                "Unexpected active transaction"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise AutomaticRecoveryWorkerError(
                "Foreign keys disabled"
            )

        connection.execute("BEGIN")

        try:

            row = connection.execute(
                """
                SELECT e.event_id,
                       e.incident_id,
                       e.incident_status,
                       e.failure_type,
                       e.status,
                       l.acquired_at
                FROM main.recovery_execution_locks AS l
                JOIN main.recovery_events AS e
                  ON e.event_id = l.event_id
                WHERE l.lock_name = ?
                """,
                ("GLOBAL_RECOVERY",),
            ).fetchone()

            if row is None:
                decision = AutomaticRecoverySelection(
                    "NO_RESERVED_RECOVERY"
                )

            elif (
                row[2] != "OPEN"
                or row[3] != "SITE_OUTAGE"
                or row[4] != "VALIDATING"
            ):
                decision = AutomaticRecoverySelection(
                    "RECOVERY_NOT_ELIGIBLE"
                )

            else:
                decision = self._select_locked(row)

            self._process_lock.assert_owned()

            connection.commit()

        except BaseException:

            connection.rollback()
            raise

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            return AutomaticRecoverySelection(
                "AUTOMATIC_RECOVERY_DISABLED"
            )

        return decision

    def _select_locked(self, row):

        connection = self._connection

        event_id, incident_id = row[0], row[1]

        if any(
            type(value) is not str
            or not value
            or len(value) > 128
            or value.strip() != value
            for value in (event_id, incident_id)
        ):
            raise AutomaticRecoveryWorkerError(
                "Invalid recovery identity"
            )

        lock_time = datetime.fromisoformat(row[5])

        if (
            lock_time.tzinfo is None
            or lock_time.utcoffset() is None
            or lock_time > datetime.now(timezone.utc)
        ):
            raise AutomaticRecoveryWorkerError(
                "Invalid lock timestamp"
            )

        audit = connection.execute(
            """
            SELECT from_status, to_status
            FROM main.recovery_audit_logs
            WHERE event_id = ?
            ORDER BY rowid
            LIMIT 3
            """,
            (event_id,),
        ).fetchall()

        if [tuple(item) for item in audit] != [
            (None, "DETECTED"),
            ("DETECTED", "VALIDATING"),
        ]:
            return AutomaticRecoverySelection(
                "AUTOMATIC_RESERVATION_HISTORY_MISMATCH"
            )

        diagnosis = connection.execute(
            """
            SELECT status, payload_sha256
            FROM main.diagnosis_event_history
            WHERE recovery_event_id = ?
              AND incident_id = ?
            """,
            (event_id, incident_id),
        ).fetchall()

        if any(
            item[0] == "resolved"
            for item in diagnosis
        ):
            return AutomaticRecoverySelection(
                "DIAGNOSIS_ALREADY_RESOLVED"
            )

        if not any(
            item[0] == "firing"
            and type(item[1]) is str
            and len(item[1]) == 64
            and all(
                char in "0123456789abcdef"
                for char in item[1]
            )
            for item in diagnosis
        ):
            return AutomaticRecoverySelection(
                "DIAGNOSIS_HISTORY_UNAVAILABLE"
            )

        operation = connection.execute(
            """
            SELECT operation_id
            FROM main.recovery_execution_operations
            WHERE event_id = ?
            LIMIT 1
            """,
            (event_id,),
        ).fetchone()

        if operation is not None:
            return AutomaticRecoverySelection(
                "EXISTING_EXECUTION_REQUIRES_RECONCILIATION"
            )

        return AutomaticRecoverySelection(
            "TRUSTED_SAFETY_EVALUATION_REQUIRED",
            AutomaticRecoveryCandidate(
                event_id=event_id,
                incident_id=incident_id,
                lock_acquired_at=lock_time,
            ),
        )


    def prepare_fencing_intent(
        self,
        *,
        candidate,
        request,
        stage_service,
    ):
        """Record fencing intent for a selected reservation.

        This method does not authorize or dispatch mutations.
        """

        from app.models.primary_fencing import (
            FencingRequest,
        )

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        if type(candidate) is not AutomaticRecoveryCandidate:
            raise TypeError("Invalid recovery candidate")

        if type(request) is not FencingRequest:
            raise TypeError("Invalid fencing request")

        if type(stage_service) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage execution service")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock is not self._process_lock
        ):
            raise AutomaticRecoveryWorkerError(
                "Stage execution context mismatch"
            )

        if (
            stage_service._lock_acquired_at
            != candidate.lock_acquired_at
        ):
            raise AutomaticRecoveryWorkerError(
                "Lock generation mismatch"
            )

        if (
            request.event_id != candidate.event_id
            or request.incident_id != candidate.incident_id
        ):
            raise AutomaticRecoveryWorkerError(
                "Request identity mismatch"
            )

        current = self.select()

        if current.candidate != candidate:
            raise AutomaticRecoveryWorkerError(
                "Automatic recovery candidate changed"
            )

        self._process_lock.assert_owned()

        raise PermissionError(
            "Atomic PostgreSQL trust and fencing intent required"
        )


    def prepare_fencing_dispatch(
        self,
        *,
        request,
        stage_service,
        safety_service,
        authorization,
    ):
        """Prepare fencing through the existing safety boundary.

        No infrastructure mutation is performed here.
        """

        from app.models.primary_fencing import (
            FencingRequest,
        )

        from app.models.recovery_execution_journal import (
            JournalStatus,
        )

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        from app.core.recovery_execution_authorization import (
            RecoveryExecutionAuthorization,
        )

        from app.services.recovery_stage_safety import (
            RecoveryStageSafetyService,
        )

        if type(request) is not FencingRequest:
            raise TypeError("Invalid fencing request")

        if type(stage_service) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage service")

        if type(safety_service) is not RecoveryStageSafetyService:
            raise TypeError("Invalid safety service")

        if type(authorization) is not RecoveryExecutionAuthorization:
            raise TypeError("Invalid execution authorization")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock is not self._process_lock
        ):
            raise AutomaticRecoveryWorkerError(
                "Execution context mismatch"
            )

        self._process_lock.assert_owned()

        connection = self._connection

        if connection.in_transaction:
            raise AutomaticRecoveryWorkerError(
                "Unexpected active transaction"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise AutomaticRecoveryWorkerError(
                "Foreign keys disabled"
            )

        latest = stage_service._repository.get_latest(
            request.operation_id
        )

        if (
            latest is None
            or latest.status is not JournalStatus.INTENT_RECORDED
            or latest.revision != 0
            or latest.operation.event_id != request.event_id
            or latest.operation.incident_id != request.incident_id
        ):
            raise AutomaticRecoveryWorkerError(
                "Fresh fencing intent required"
            )

        def policy_allows():

            self._process_lock.assert_owned()

            if os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true":
                return False

            row = connection.execute(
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
                """,
                (request.event_id,),
            ).fetchone()

            if (
                row is None
                or tuple(row[:4]) != (
                    request.incident_id,
                    "OPEN",
                    "SITE_OUTAGE",
                    "VALIDATING",
                )
                or datetime.fromisoformat(row[4])
                    != latest.operation.lock_acquired_at
            ):
                return False

            resolved = connection.execute(
                """
                SELECT 1
                FROM main.diagnosis_event_history
                WHERE recovery_event_id = ?
                  AND incident_id = ?
                  AND status = 'resolved'
                LIMIT 1
                """,
                (
                    request.event_id,
                    request.incident_id,
                ),
            ).fetchone()

            return resolved is None

        if not policy_allows():

            stage_service.interrupt_stage(
                request=request,
                reason="AUTOMATIC_EXECUTION_POLICY_BLOCKED",
            )

            return None

        try:

            from app.services.postgres_fencing_dispatch_trust import (
                FencingDispatchTrustValidator,
            )

            trust_validator = FencingDispatchTrustValidator(
                connection=connection,
                process_lock=self._process_lock,
            )

            trust_before = trust_validator.validate(
                request=request,
                stage_service=stage_service,
                expected_status=JournalStatus.INTENT_RECORDED,
            )

            prepared = stage_service.prepare_mutation_dispatch(
                request=request,
                safety_service=safety_service,
                authorization=authorization,
            )

            if not policy_allows():
                raise AutomaticRecoveryWorkerError(
                    "Automatic execution policy changed"
                )

            self._process_lock.assert_owned()

            assessment, dispatch = prepared

            stage_service.assert_dispatch_context(
                request=request,
                dispatch=dispatch,
            )

            trust_after = trust_validator.validate(
                request=request,
                stage_service=stage_service,
                expected_status=JournalStatus.DISPATCHING,
            )

            if trust_after != trust_before:
                raise AutomaticRecoveryWorkerError(
                    "Fencing trust changed during dispatch"
                )

            if not policy_allows():
                raise AutomaticRecoveryWorkerError(
                    "Automatic execution policy changed"
                )

            self._process_lock.assert_owned()

            return prepared

        except Exception:

            # Do not retry an uncertain dispatch.
            # The existing interruption service preserves
            # journal history and the global recovery lock.

            stage_service.interrupt_stage(
                request=request,
                reason="AUTOMATIC_FENCING_PREPARATION_INTERRUPTED",
            )

            return None


    def recover_aws_submission(self, *, operation_id):
        """Recover durable AWS submission records offline.

        Never submit an AWS mutation, authorize promotion,
        or release the global recovery lock.
        """
        from app.db.aws_submission_guard import (
            AWSSubmissionGuard,
        )
        from app.db.aws_fencing_record_repository import (
            AWSFencingRecordRepository,
        )
        from app.db.recovery_execution_journal_repository import (
            RecoveryExecutionJournalRepository,
        )
        from app.db.recovery_orchestration_repository import (
            RecoveryOrchestrationRepository,
        )
        from app.services.aws_submission_recovery import (
            assess_submission_recovery,
        )
        from app.services.recovery_execution_journal import (
            build_journal_operation,
        )
        from app.services.aws_fencing_execution import (
            AWSFencingExecutionDecision,
        )
        from app.models.primary_fencing import FencingRequest
        from app.models.recovery import RecoveryStatus
        from app.models.recovery_execution_journal import (
            JournalStatus,
            STAGE_ORDER,
        )

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise AutomaticRecoveryWorkerError(
                "Automatic recovery disabled"
            )

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()

        if connection.in_transaction:
            raise AutomaticRecoveryWorkerError(
                "Unexpected active transaction"
            )

        guard = AWSSubmissionGuard(
            connection=connection,
            process_lock=process_lock,
        )

        repository = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        latest = repository.get_latest(operation_id)

        if latest is None:
            raise AutomaticRecoveryWorkerError(
                "Journal operation missing"
            )

        operation = latest.operation

        if (
            operation.operation_id != operation_id
            or operation.stage != STAGE_ORDER[0]
        ):
            raise AutomaticRecoveryWorkerError(
                "Invalid fencing operation"
            )

        def active_status():
            process_lock.assert_owned()

            row = connection.execute("""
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
            """, (operation.event_id,)).fetchone()

            if (
                row is None
                or tuple(row[:3]) != (
                    operation.incident_id,
                    "OPEN",
                    "SITE_OUTAGE",
                )
                or datetime.fromisoformat(row[4])
                    != operation.lock_acquired_at
            ):
                raise AutomaticRecoveryWorkerError(
                    "Recovery ownership mismatch"
                )

            status = RecoveryStatus(row[3])

            if status not in (
                RecoveryStatus.VALIDATING,
                RecoveryStatus.HOLD,
            ):
                raise AutomaticRecoveryWorkerError(
                    "Unsupported recovery state"
                )

            return status

        active_status()

        def hold(reason, update_id=None, persisted=False):
            current = active_status()

            if current is RecoveryStatus.VALIDATING:
                from app.services.recovery_runtime_context import (
                    restore_runtime_context,
                )

                process_lock.assert_owned()

                if connection.in_transaction:
                    raise AutomaticRecoveryWorkerError(
                        "Unexpected active transaction"
                    )

                current_entry = repository.get_latest(
                    operation_id
                )

                if (
                    current_entry is None
                    or current_entry.operation != operation
                ):
                    raise AutomaticRecoveryWorkerError(
                        "Recovery journal identity changed"
                    )

                restored = None

                if current_entry.status in (
                    JournalStatus.INTENT_RECORDED,
                    JournalStatus.DISPATCHING,
                    JournalStatus.RESULT_RECORDED,
                    JournalStatus.RECONCILE_REQUIRED,
                    JournalStatus.HOLD,
                ):
                    try:
                        restored = restore_runtime_context(
                            connection=connection,
                            process_lock=process_lock,
                            entry=current_entry,
                        )
                    except Exception:
                        process_lock.assert_owned()

                        if connection.in_transaction:
                            raise

                if restored is not None:
                    if (
                        restored.entry != current_entry
                        or restored.dispatch_authorized is not False
                        or restored.promotion_authorized is not False
                        or restored.retry_authorized is not False
                        or restored.lock_release_authorized is not False
                    ):
                        raise AutomaticRecoveryWorkerError(
                            "Restored recovery authority conflict"
                        )

                    restored.stage_service.interrupt_stage(
                        request=restored.request,
                        reason=reason,
                    )

                    process_lock.assert_owned()

                    if connection.in_transaction:
                        raise AutomaticRecoveryWorkerError(
                            "Unexpected interruption transaction"
                        )

                    saved = repository.get_latest(
                        operation_id
                    )

                    if (
                        saved is None
                        or saved.operation != operation
                        or saved.status is not JournalStatus.HOLD
                    ):
                        raise AutomaticRecoveryWorkerError(
                            "AWS journal interruption incomplete"
                        )

                else:
                    # Preserve the existing fail-closed event
                    # boundary when the durable context cannot
                    # safely authorize a journal transition.
                    states = RecoveryOrchestrationRepository(
                        connection=connection,
                        process_lock=process_lock,
                    )

                    states.transition_owned(
                        event_id=operation.event_id,
                        incident_id=operation.incident_id,
                        attempt_id=operation.attempt_id,
                        lock_acquired_at=operation.lock_acquired_at,
                        expected_status=RecoveryStatus.VALIDATING,
                        new_status=RecoveryStatus.HOLD,
                        reason=reason,
                    )

            process_lock.assert_owned()

            if connection.in_transaction:
                raise AutomaticRecoveryWorkerError(
                    "Unexpected recovery transaction"
                )

            if active_status() is not RecoveryStatus.HOLD:
                raise AutomaticRecoveryWorkerError(
                    "HOLD persistence failed"
                )

            return AWSFencingExecutionDecision(
                reason=reason,
                update_id=update_id,
                receipt_persisted=persisted,
                reconcile_required=True,
            )

        guard.install_schema()

        guard_record = guard.load(
            operation_id=operation_id
        )

        aws = AWSFencingRecordRepository(connection)

        try:
            aws_record = aws.load(
                operation_id=operation_id
            )

            if type(aws_record) is not dict:
                return hold("AWS_RECOVERY_RECORD_MISSING")

            request = FencingRequest.model_validate(
                aws_record["request"]
            )

        except Exception:
            return hold("AWS_RECOVERY_RECORD_INVALID")

        expected = build_journal_operation(
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
        )

        if expected != operation:
            return hold("AWS_RECOVERY_IDENTITY_MISMATCH")

        decision = assess_submission_recovery(
            operation_id=operation_id,
            guard_record=guard_record,
            aws_record=aws_record,
        )

        history = repository.get_history(operation_id)

        evidence = (
            "aws:eks:update:" + decision.update_id
            if decision.update_id is not None
            else None
        )

        from app.models.primary_fencing import (
            FencingExecutionResult,
            FencingExecutionStatus,
        )
        from app.models.recovery_execution_journal import (
            JournalExecutionOutcome,
        )
        from app.services.recovery_execution_journal import (
            RecoveryExecutionJournalService,
        )

        receipt_result = None

        if decision.journal_review_required:
            try:
                receipt_result = (
                    FencingExecutionResult.model_validate(
                        aws_record["receipt"]["result"]
                    )
                )

                if (
                    receipt_result.request != request
                    or receipt_result.status
                        is not FencingExecutionStatus.REQUESTED
                    or receipt_result.executor
                        != "aws:eks-fencing"
                    or receipt_result.reason
                        != "AWS_UPDATE_ACCEPTED_NOT_VERIFIED"
                ):
                    raise ValueError(
                        "Invalid durable receipt result"
                    )

            except Exception:
                return hold(
                    "AWS_RECOVERY_RECEIPT_INVALID",
                    decision.update_id,
                    True,
                )

        if (
            decision.journal_review_required
            and evidence is not None
            and receipt_result is not None
            and latest.status is JournalStatus.DISPATCHING
        ):
            if active_status() is not RecoveryStatus.VALIDATING:
                return hold(
                    "AWS_JOURNAL_REPAIR_REQUIRES_REVIEW",
                    decision.update_id,
                    True,
                )

            try:
                process_lock.assert_owned()

                journal = RecoveryExecutionJournalService(
                    repository=repository
                )

                journal.repair_aws_durable_receipt(
                    connection=connection,
                    process_lock=process_lock,
                    operation_id=operation_id,
                )

                process_lock.assert_owned()

                latest = repository.get_latest(operation_id)
                history = repository.get_history(operation_id)

            except Exception:
                return hold(
                    "AWS_JOURNAL_RESULT_REPAIR_FAILED",
                    decision.update_id,
                    True,
                )

        journal_matches = (
            receipt_result is not None
            and decision.journal_review_required
            and evidence is not None
            and latest.status
                is JournalStatus.RESULT_RECORDED
            and latest.operation == operation
            and latest.execution_evidence_reference
                == evidence
            and latest.outcome
                is JournalExecutionOutcome.REQUESTED
            and latest.executor == receipt_result.executor
            and latest.execution_completed_at
                == receipt_result.completed_at
            and latest.reason == (
                "Execution result metadata recorded: "
                + JournalExecutionOutcome.REQUESTED.value
                + "; independent verification required"
            )
            and any(
                entry.status
                    is JournalStatus.RESULT_RECORDED
                and entry.operation == operation
                and entry.execution_evidence_reference
                    == evidence
                for entry in history
            )
        )

        if journal_matches:
            active_status()

            if decision.receipt_repair_candidate:
                try:
                    guard.confirm_receipt(
                        operation_id=operation_id,
                        update_id=decision.update_id,
                    )
                except Exception:
                    return hold(
                        "AWS_RECEIPT_CONFIRMATION_FAILED",
                        decision.update_id,
                        True,
                    )

            confirmed = guard.load(
                operation_id=operation_id
            )

            if (
                confirmed is None
                or confirmed["state"]
                    != "RECEIPT_CONFIRMED"
                or confirmed["update_id"]
                    != decision.update_id
            ):
                return hold(
                    "AWS_RECEIPT_CONFIRMATION_MISMATCH"
                )

            active_status()

            return AWSFencingExecutionDecision(
                reason="AWS_RECEIPT_RECOVERY_CONFIRMED",
                update_id=decision.update_id,
                receipt_persisted=True,
                journal_result_persisted=True,
            )

        if (
            guard_record is not None
            and guard_record["state"]
                == "SUBMISSION_STARTED"
        ):
            active_status()

            guard.require_reconciliation(
                operation_id=operation_id
            )

        return hold(
            "AWS_SUBMISSION_RECOVERY_REQUIRED",
            decision.update_id,
            decision.update_id is not None,
        )

    def poll_aws_submission(
        self,
        *,
        operation_id,
        read_clients,
        timeout_seconds=120,
        interval_seconds=5,
        max_attempts=30,
    ):
        """Poll a durable AWS submission in isolation.

        Never grants fencing, promotion or mutation authority.
        """

        import os
        from pathlib import Path
        from datetime import datetime
        from uuid import UUID

        from app.db.aws_submission_guard import (
            AWSSubmissionGuard,
        )
        from app.db.aws_fencing_record_repository import (
            AWSFencingRecordRepository,
        )
        from app.db.aws_polling_repository import (
            AWSPollingRepository,
        )
        from app.db.recovery_execution_journal_repository import (
            RecoveryExecutionJournalRepository,
        )
        from app.services.aws_fencing_polling import (
            poll_persisted_update,
        )
        from app.services.aws_polling_completion import (
            complete_polling,
        )
        from app.services.aws_fencing_journal import (
            assess_aws_journal,
        )
        from app.models.recovery_execution_journal import (
            JournalStatus,
            STAGE_ORDER,
        )

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise RuntimeError("Automatic recovery disabled")

        if (
            type(operation_id) is not str
            or str(UUID(operation_id)) != operation_id
            or UUID(operation_id).int == 0
        ):
            raise ValueError("Invalid operation identity")

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Existing transaction")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys disabled")

        database = connection.execute(
            "PRAGMA database_list"
        ).fetchall()

        main = next(
            row[2] for row in database
            if row[1] == "main"
        )

        path = Path(main).resolve()

        if (
            not main
            or not path.is_relative_to(Path("/tmp"))
            or not any(
                part.startswith("pytest-")
                for part in path.parts
            )
        ):
            raise RuntimeError(
                "Isolated database required"
            )

        aws = AWSFencingRecordRepository(connection)

        journals = RecoveryExecutionJournalRepository(
            connection=connection
        )

        outcomes = AWSPollingRepository(connection)

        guards = AWSSubmissionGuard(
            connection=connection,
            process_lock=process_lock,
        )

        latest = journals.get_latest(operation_id)

        if latest is None:
            raise RuntimeError("Missing journal")

        operation = latest.operation

        if (
            operation.operation_id != operation_id
            or operation.stage != STAGE_ORDER[0]
        ):
            raise RuntimeError("Invalid fencing operation")

        def active_status():
            process_lock.assert_owned()

            if os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true":
                raise RuntimeError(
                    "Automatic recovery disabled"
                )

            row = connection.execute("""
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
            """, (operation.event_id,)).fetchone()

            if (
                row is None
                or tuple(row[:3]) != (
                    operation.incident_id,
                    "OPEN",
                    "SITE_OUTAGE",
                )
                or datetime.fromisoformat(row[4])
                    != operation.lock_acquired_at
            ):
                raise RuntimeError(
                    "Recovery context changed"
                )

            return row[3]

        current = active_status()

        stored = outcomes.load(
            operation_id=operation_id
        )

        if stored is not None:
            if current not in ("VALIDATING", "HOLD"):
                raise RuntimeError(
                    "Unexpected recovery state"
                )

            if (
                stored.verification_candidate
                and current != "VALIDATING"
            ):
                raise RuntimeError(
                    "Verification context inactive"
                )

            record = aws.load(
                operation_id=operation_id
            )

            guard = guards.load(
                operation_id=operation_id
            )

            if (
                guard is None
                or guard["state"] != "RECEIPT_CONFIRMED"
                or guard["update_id"] != record["update_id"]
                or guard["retry_authorized"] is not False
                or guard["live_mutation_authorized"] is not False
            ):
                raise RuntimeError(
                    "Polling guard mismatch"
                )

            return complete_polling(
                connection=connection,
                process_lock=process_lock,
                operation_id=operation_id,
                decision=stored,
            )

        if current != "VALIDATING":
            raise RuntimeError(
                "Fencing polling requires VALIDATING"
            )

        recovery = self.recover_aws_submission(
            operation_id=operation_id
        )

        if (
            recovery.reason
            != "AWS_RECEIPT_RECOVERY_CONFIRMED"
            or recovery.reconcile_required
        ):
            return recovery

        record = aws.load(
            operation_id=operation_id
        )

        latest = journals.get_latest(operation_id)

        guard = guards.load(
            operation_id=operation_id
        )

        if (
            latest is None
            or latest.operation != operation
            or latest.status is not JournalStatus.RESULT_RECORDED
            or latest.revision != 2
            or guard is None
            or guard["state"] != "RECEIPT_CONFIRMED"
            or guard["update_id"] != record["update_id"]
            or guard["retry_authorized"] is not False
            or guard["live_mutation_authorized"] is not False
        ):
            raise RuntimeError(
                "Invalid durable polling context"
            )

        if not assess_aws_journal(
            record=record,
            journal=latest,
        ).polling_candidate:
            raise RuntimeError(
                "Invalid polling journal"
            )

        def context_guard():
            if active_status() != "VALIDATING":
                return False

            if connection.in_transaction:
                return False

            return (
                guards.load(
                    operation_id=operation_id
                ) == guard
                and aws.load(
                    operation_id=operation_id
                ) == record
                and journals.get_latest(
                    operation_id
                ) == latest
            )

        if not context_guard():
            raise RuntimeError(
                "Polling context changed"
            )

        decision = poll_persisted_update(
            aws_repository=aws,
            journal_repository=journals,
            operation_id=operation_id,
            read_clients=read_clients,
            process_lock=process_lock,
            context_guard=context_guard,
            timeout_seconds=timeout_seconds,
            interval_seconds=interval_seconds,
            max_attempts=max_attempts,
        )

        if not context_guard():
            raise RuntimeError(
                "Polling context changed before persistence"
            )

        if decision.update_id != record["update_id"]:
            raise RuntimeError(
                "Polling update identity mismatch"
            )

        completion = complete_polling(
            connection=connection,
            process_lock=process_lock,
            operation_id=operation_id,
            decision=decision,
        )

        process_lock.assert_owned()

        return completion

    def hold_unverified_aws_fencing(
        self,
        *,
        operation_id,
    ):
        """Fail closed when persistent fencing is unproven.

        This isolated path cannot establish fencing authority.
        A successful AWS update is not independent evidence.
        """

        import os
        from pathlib import Path
        from datetime import datetime
        from uuid import UUID

        from app.db.aws_submission_guard import (
            AWSSubmissionGuard,
        )
        from app.db.aws_fencing_record_repository import (
            AWSFencingRecordRepository,
        )
        from app.db.aws_polling_repository import (
            AWSPollingRepository,
        )
        from app.db.recovery_execution_journal_repository import (
            RecoveryExecutionJournalRepository,
        )
        from app.db.recovery_orchestration_repository import (
            RecoveryOrchestrationRepository,
        )
        from app.services.recovery_execution_journal import (
            RecoveryExecutionJournalService,
            build_journal_operation,
        )
        from app.services.aws_fencing_execution import (
            AWSFencingExecutionDecision,
        )
        from app.services.aws_fencing_journal import (
            assess_aws_journal,
        )
        from app.models.primary_fencing import (
            FencingRequest,
        )
        from app.models.recovery import (
            RecoveryStatus,
        )
        from app.models.recovery_execution_journal import (
            JournalStatus,
            STAGE_ORDER,
        )

        reason = "AWS_PERSISTENT_FENCING_UNVERIFIED"

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise RuntimeError("Automatic recovery disabled")

        if (
            type(operation_id) is not str
            or str(UUID(operation_id)) != operation_id
            or UUID(operation_id).int == 0
        ):
            raise ValueError("Invalid operation identity")

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Existing transaction")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys disabled")

        main = next(
            row[2]
            for row in connection.execute(
                "PRAGMA database_list"
            )
            if row[1] == "main"
        )

        path = Path(main).resolve()

        if (
            not main
            or not path.is_relative_to(Path("/tmp"))
            or not any(
                part.startswith("pytest-")
                for part in path.parts
            )
        ):
            raise RuntimeError("Isolated database required")

        aws = AWSFencingRecordRepository(connection)

        outcomes = AWSPollingRepository(connection)

        guards = AWSSubmissionGuard(
            connection=connection,
            process_lock=process_lock,
        )

        repository = RecoveryExecutionJournalRepository(
            connection=connection
        )

        journal = RecoveryExecutionJournalService(
            repository=repository
        )

        states = RecoveryOrchestrationRepository(
            connection=connection,
            process_lock=process_lock,
        )

        record = aws.load(
            operation_id=operation_id
        )

        outcome = outcomes.load(
            operation_id=operation_id
        )

        guard = guards.load(
            operation_id=operation_id
        )

        latest = repository.get_latest(operation_id)

        if latest is None:
            raise RuntimeError("Missing fencing journal")

        operation = latest.operation

        request = FencingRequest.model_validate(
            record["request"]
        )

        if (
            operation.operation_id != operation_id
            or operation.stage != STAGE_ORDER[0]
            or build_journal_operation(
                request=request,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
            ) != operation
        ):
            raise RuntimeError("Fencing identity mismatch")

        if (
            record["state"] != "RECEIPT_RECORDED"
            or outcome is None
            or outcome.update_id != record["update_id"]
            or outcome.update_status != "Successful"
            or outcome.verification_candidate is not True
            or outcome.reconcile_required is not False
            or outcome.persistent_fence_confirmed is not False
            or guard is None
            or guard["state"] != "RECEIPT_CONFIRMED"
            or guard["update_id"] != record["update_id"]
            or guard["retry_authorized"] is not False
            or guard["live_mutation_authorized"] is not False
        ):
            raise RuntimeError("Invalid polling evidence")

        def active_status():
            process_lock.assert_owned()

            if os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true":
                raise RuntimeError("Automatic recovery disabled")

            row = connection.execute("""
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
            """, (operation.event_id,)).fetchone()

            if (
                row is None
                or tuple(row[:3]) != (
                    operation.incident_id,
                    "OPEN",
                    "SITE_OUTAGE",
                )
                or datetime.fromisoformat(row[4])
                    != operation.lock_acquired_at
            ):
                raise RuntimeError("Recovery context changed")

            return RecoveryStatus(row[3])

        current = active_status()

        if current not in (
            RecoveryStatus.VALIDATING,
            RecoveryStatus.HOLD,
        ):
            raise RuntimeError("Invalid recovery state")

        history = repository.get_history(operation_id)

        if latest.status is JournalStatus.RESULT_RECORDED:

            if current is not RecoveryStatus.VALIDATING:
                raise RuntimeError("Inactive fencing context")

            if not assess_aws_journal(
                record=record,
                journal=latest,
            ).polling_candidate:
                raise RuntimeError("Invalid fencing journal")

            process_lock.assert_owned()

            journal.record_reconcile_required(
                request=request,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                reason=reason,
            )

        elif latest.status is JournalStatus.RECONCILE_REQUIRED:

            if (
                latest.reason != reason
                or latest.revision != 3
                or len(history) != 4
                or not assess_aws_journal(
                    record=record,
                    journal=history[-2],
                ).polling_candidate
            ):
                raise RuntimeError(
                    "Conflicting reconciliation context"
                )

        else:
            raise RuntimeError("Unsupported journal state")

        latest = repository.get_latest(operation_id)

        if (
            latest is None
            or latest.operation != operation
            or latest.status is not JournalStatus.RECONCILE_REQUIRED
            or latest.reason != reason
        ):
            raise RuntimeError("Reconciliation persistence failed")

        if (
            aws.load(operation_id=operation_id) != record
            or outcomes.load(operation_id=operation_id) != outcome
            or guards.load(operation_id=operation_id) != guard
        ):
            raise RuntimeError("Durable evidence changed")

        current = active_status()

        if current is RecoveryStatus.VALIDATING:
            states.transition_owned(
                event_id=operation.event_id,
                incident_id=operation.incident_id,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                expected_status=RecoveryStatus.VALIDATING,
                new_status=RecoveryStatus.HOLD,
                reason=reason,
            )

        if active_status() is not RecoveryStatus.HOLD:
            raise RuntimeError("HOLD persistence failed")

        process_lock.assert_owned()

        return AWSFencingExecutionDecision(
            reason=reason,
            update_id=record["update_id"],
            receipt_persisted=True,
            journal_result_persisted=True,
            reconcile_required=True,
        )


    def assess_aws_durable_evidence(
        self,
        *,
        connection,
        process_lock,
        operation_id,
        observation_checked_at,
        context_guard,
    ):
        """Read-only evidence assessment; grants no authority."""
        from app.services.aws_durable_fencing_evidence import (
            assess_durable_fencing_evidence,
        )

        return assess_durable_fencing_evidence(
            connection=connection,
            process_lock=process_lock,
            operation_id=operation_id,
            observation_checked_at=observation_checked_at,
            context_guard=context_guard,
        )

    def continue_aws_fencing(
        self,
        *,
        operation_id,
        read_clients,
        timeout_seconds=120,
        interval_seconds=5,
        max_attempts=30,
    ):
        """Continue isolated AWS fencing without promotion authority.

        A successful AWS update is not persistent fencing evidence.
        """

        import os
        from pathlib import Path
        from uuid import UUID

        from app.db.recovery_execution_journal_repository import (
            RecoveryExecutionJournalRepository,
        )
        from app.models.recovery_execution_journal import (
            JournalStatus,
            STAGE_ORDER,
        )

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise RuntimeError("Automatic recovery disabled")

        if (
            type(operation_id) is not str
            or str(UUID(operation_id)) != operation_id
            or UUID(operation_id).int == 0
        ):
            raise ValueError("Invalid operation identity")

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Existing transaction")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys disabled")

        main = next(
            row[2]
            for row in connection.execute(
                "PRAGMA database_list"
            )
            if row[1] == "main"
        )

        path = Path(main).resolve()

        if (
            not main
            or not path.is_relative_to(Path("/tmp"))
            or not any(
                part.startswith("pytest-")
                for part in path.parts
            )
        ):
            raise RuntimeError("Isolated database required")

        repository = RecoveryExecutionJournalRepository(
            connection=connection
        )

        latest = repository.get_latest(operation_id)

        if latest is None:
            raise RuntimeError("Missing fencing journal")

        if (
            latest.operation.operation_id != operation_id
            or latest.operation.stage != STAGE_ORDER[0]
        ):
            raise RuntimeError("Invalid fencing operation")

        # Recover an interruption after the reconciliation
        # journal entry but before the HOLD transition.

        if (
            latest.status is JournalStatus.RECONCILE_REQUIRED
            and latest.reason
                == "AWS_PERSISTENT_FENCING_UNVERIFIED"
        ):
            return self.hold_unverified_aws_fencing(
                operation_id=operation_id
            )

        decision = self.poll_aws_submission(
            operation_id=operation_id,
            read_clients=read_clients,
            timeout_seconds=timeout_seconds,
            interval_seconds=interval_seconds,
            max_attempts=max_attempts,
        )

        process_lock.assert_owned()

        if (
            decision.promotion_authorized
            or decision.retry_authorized
            or decision.lock_release_authorized
        ):
            raise RuntimeError(
                "Unexpected AWS recovery authority"
            )

        if getattr(
            decision,
            "verification_candidate",
            False,
        ) is True:

            if decision.reason != (
                "INDEPENDENT_FENCING_VERIFICATION_REQUIRED"
            ):
                raise RuntimeError(
                    "Unexpected verification candidate"
                )

            return self.hold_unverified_aws_fencing(
                operation_id=operation_id
            )

        return decision

    def recover_cnpg_submission(self, *, operation_id):
        """Stop uncertain isolated CNPG submissions.

        Never retry promotion, verify promotion, or release
        the global recovery lock.
        """
        import os
        import json
        from datetime import datetime
        from uuid import UUID

        from app.models.cnpg_promotion import (
            CNPGPromotionRequest,
        )
        from app.models.recovery import RecoveryStatus
        from app.models.recovery_execution_journal import (
            JournalStatus,
            STAGE_ORDER,
        )
        from app.db.recovery_execution_journal_repository import (
            RecoveryExecutionJournalRepository,
        )
        from app.db.recovery_orchestration_repository import (
            RecoveryOrchestrationRepository,
        )
        from app.services.recovery_execution_journal import (
            RecoveryExecutionJournalService,
            build_journal_operation,
        )
        from app.services.cnpg_promotion_sdk import (
            _check_database,
            install_schema,
        )
        from app.services.cnpg_stage_execution import (
            CNPGStageDecision,
        )

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise RuntimeError("Automatic recovery disabled")

        if (
            type(operation_id) is not str
            or str(UUID(operation_id)) != operation_id
            or UUID(operation_id).int == 0
        ):
            raise ValueError("Invalid CNPG operation ID")

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()
        _check_database(connection)

        repository = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        latest = repository.get_latest(operation_id)

        if latest is None:
            raise RuntimeError("CNPG journal operation missing")

        operation = latest.operation

        if (
            operation.operation_id != operation_id
            or operation.stage != STAGE_ORDER[1]
        ):
            raise RuntimeError("Invalid CNPG journal stage")

        def active_status():
            process_lock.assert_owned()

            row = connection.execute("""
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
            """, (operation.event_id,)).fetchone()

            if (
                row is None
                or tuple(row[:3]) != (
                    operation.incident_id,
                    "OPEN",
                    "SITE_OUTAGE",
                )
                or datetime.fromisoformat(row[4])
                    != operation.lock_acquired_at
            ):
                raise RuntimeError(
                    "CNPG recovery ownership mismatch"
                )

            status = RecoveryStatus(row[3])

            if status not in (
                RecoveryStatus.RECOVERING,
                RecoveryStatus.HOLD,
            ):
                raise RuntimeError(
                    "Unsupported CNPG recovery state"
                )

            return status

        current = active_status()

        if latest.status not in (
            JournalStatus.DISPATCHING,
            JournalStatus.RESULT_RECORDED,
            JournalStatus.RECONCILE_REQUIRED,
            JournalStatus.HOLD,
        ):
            raise RuntimeError(
                "CNPG operation is not recoverable"
            )

        install_schema(connection)

        row = connection.execute("""
            SELECT request_json,
                   state,
                   receipt_json
            FROM main.cnpg_sdk_submissions
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()

        if row is None:
            raise RuntimeError(
                "CNPG submission record missing; manual review required"
            )

        request = CNPGPromotionRequest.model_validate(
            json.loads(row[0])
        )

        expected = build_journal_operation(
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
        )

        if expected != operation:
            raise RuntimeError(
                "CNPG submission identity mismatch"
            )

        predecessor = repository.get_latest(
            request.fencing_operation_id
        )

        if (
            predecessor is None
            or predecessor.operation.stage != STAGE_ORDER[0]
            or predecessor.operation.event_id != operation.event_id
            or predecessor.operation.incident_id != operation.incident_id
            or predecessor.operation.attempt_id != operation.attempt_id
            or predecessor.operation.lock_acquired_at
                != operation.lock_acquired_at
        ):
            raise RuntimeError(
                "CNPG predecessor identity mismatch"
            )

        if row[1] == "SUBMISSION_STARTED":
            reason = "CNPG_INTERRUPTED_SUBMISSION"

        elif row[1] == "RECONCILE_REQUIRED":
            reason = "CNPG_SUBMISSION_RECONCILIATION_REQUIRED"

        elif row[1] == "RECEIPT_RECORDED":
            reason = "CNPG_INDEPENDENT_VERIFICATION_REQUIRED"

        else:
            raise RuntimeError("Invalid CNPG submission state")

        receipt_present = (
            row[1] == "RECEIPT_RECORDED"
            and row[2] is not None
        )

        journal = RecoveryExecutionJournalService(
            repository=repository,
        )

        values = {
            "request": request,
            "attempt_id": operation.attempt_id,
            "lock_acquired_at": operation.lock_acquired_at,
        }

        process_lock.assert_owned()

        if repository.get_latest(operation_id) != latest:
            raise RuntimeError("CNPG journal changed")

        if active_status() != current:
            raise RuntimeError("CNPG recovery context changed")

        if latest.status in (
            JournalStatus.DISPATCHING,
            JournalStatus.RESULT_RECORDED,
        ):
            if current is not RecoveryStatus.RECOVERING:
                raise RuntimeError(
                    "CNPG journal requires manual reconciliation"
                )

            latest = journal.record_reconcile_required(
                **values,
                reason=reason,
            )

        if latest.status is JournalStatus.RECONCILE_REQUIRED:
            if current is not RecoveryStatus.RECOVERING:
                raise RuntimeError(
                    "CNPG HOLD journal requires manual review"
                )

            latest = journal.record_hold(
                **values,
                reason=reason,
            )

        if (
            latest.status is not JournalStatus.HOLD
            or repository.get_latest(operation_id) != latest
        ):
            raise RuntimeError("CNPG journal HOLD not confirmed")

        process_lock.assert_owned()

        if active_status() is RecoveryStatus.RECOVERING:
            states = RecoveryOrchestrationRepository(
                connection=connection,
                process_lock=process_lock,
            )

            states.transition_owned(
                event_id=operation.event_id,
                incident_id=operation.incident_id,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                expected_status=RecoveryStatus.RECOVERING,
                new_status=RecoveryStatus.HOLD,
                reason=reason,
            )

        if active_status() is not RecoveryStatus.HOLD:
            raise RuntimeError("CNPG event HOLD not confirmed")

        process_lock.assert_owned()

        return CNPGStageDecision(
            reason=reason,
            receipt_persisted=receipt_present,
            hold_recorded=True,
            reconcile_required=True,
        )


    def submit_aws_fencing(
        self,
        *,
        request,
        plan,
        dispatch,
        stage_service,
        mutation_client,
    ):
        """Submit an authorized isolated AWS fencing operation."""
        import os

        from app.services.aws_fencing_execution import (
            record_sdk_submission,
            validate_execution_plan,
        )

        from app.services.aws_fencing_mutation_client import (
            AWSFencingMutationClient,
        )

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise RuntimeError("Automatic recovery disabled")

        if type(mutation_client) is not AWSFencingMutationClient:
            raise TypeError("Invalid AWS mutation client")

        self._process_lock.assert_owned()

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock is not self._process_lock
        ):
            raise RuntimeError("Stage execution context mismatch")

        validate_execution_plan(
            request=request,
            plan=plan,
        )

        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        decision = record_sdk_submission(
            connection=self._connection,
            process_lock=self._process_lock,
            stage_service=stage_service,
            request=request,
            plan=plan,
            dispatch=dispatch,
            mutation_client=mutation_client,
        )

        self._process_lock.assert_owned()

        return decision


    def submit_approved_aws_fencing(self, *, request, plan, dispatch, stage_service, mutation_client, approval_path):
        """Submit an authorized isolated AWS fencing operation."""
        import os
        from app.services.aws_fencing_execution import record_approved_live_submission, validate_execution_plan
        from app.services.aws_fencing_mutation_client import AWSFencingMutationClient
        if os.environ.get('ELDERBERRY_AUTO_RECOVERY_ENABLED') != 'true':
            raise RuntimeError('Automatic recovery disabled')
        if type(mutation_client) is not AWSFencingMutationClient:
            raise TypeError('Invalid AWS mutation client')
        self._process_lock.assert_owned()
        if stage_service._connection is not self._connection or stage_service._process_lock is not self._process_lock:
            raise RuntimeError('Stage execution context mismatch')
        validate_execution_plan(request=request, plan=plan)
        stage_service.assert_dispatch_context(request=request, dispatch=dispatch)
        decision = record_approved_live_submission(connection=self._connection, process_lock=self._process_lock, stage_service=stage_service, request=request, plan=plan, dispatch=dispatch, mutation_client=mutation_client, approval_path=approval_path)
        self._process_lock.assert_owned()
        return decision


    @classmethod
    def start_runtime(
        cls,
        *,
        connection,
        process_lock,
    ):
        """Initialize storage before selecting recovery work."""

        from app.db.database import (
            init_worker_runtime_schema,
        )

        if cls is not AutomaticRecoveryWorker:
            raise TypeError(
                "Exact recovery worker required"
            )

        process_lock.assert_owned()

        init_worker_runtime_schema(
            connection=connection,
            process_lock=process_lock,
        )

        process_lock.assert_owned()

        worker = cls(
            connection=connection,
            process_lock=process_lock,
        )

        if connection.in_transaction:
            raise RuntimeError(
                "Worker initialization left active transaction"
            )

        process_lock.assert_owned()

        return worker


    def evaluate_live_candidate(self):
        """Collect live evidence without mutation authority."""

        from app.services.live_infrastructure_provider import (
            build_live_provider,
        )

        selection = self.select()

        if selection.candidate is None:

            return {
                "selection": selection,
                "evidence": None,
                "prerequisites_satisfied": False,
                "dispatch_authorized": False,
                "promotion_authorized": False,
                "lock_release_authorized": False,
                "reason": selection.reason,
            }

        candidate = selection.candidate

        provider = build_live_provider()

        observed = provider.collect(
            candidate.incident_id
        )

        current = self.select()

        if current.candidate != candidate:

            return {
                "selection": current,
                "evidence": None,
                "prerequisites_satisfied": False,
                "dispatch_authorized": False,
                "promotion_authorized": False,
                "lock_release_authorized": False,
                "reason": "RECOVERY_CONTEXT_CHANGED",
            }

        required = (
            observed.recovery_site,
            observed.replication,
            observed.standby_readiness,
        )

        satisfied = all(
            getattr(item.status, "value", item.status)
            == "PASS"
            for item in required
        )

        return {
            "selection": selection,
            "evidence": observed,
            "prerequisites_satisfied": satisfied,
            "dispatch_authorized": False,
            "promotion_authorized": False,
            "lock_release_authorized": False,
            "reason": (
                "STAGE_SAFETY_REVALIDATION_REQUIRED"
                if satisfied
                else "LIVE_SAFETY_PREREQUISITES_UNSATISFIED"
            ),
        }


    def run_initial_live_validation(self):
        """Run initial validation without mutation authority."""

        import os
        from uuid import uuid4
        from pathlib import Path

        from app.models.recovery import RecoveryStatus
        from app.db.recovery_orchestration_repository import (
            RecoveryOrchestrationRepository,
        )

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError(
                "Idle connection required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError(
                "Foreign keys required"
            )

        databases = connection.execute(
            "PRAGMA database_list"
        ).fetchall()

        main = [
            row[2] for row in databases
            if row[1] == "main"
        ]

        if len(main) != 1 or not main[0]:
            raise RuntimeError(
                "File-backed database required"
            )

        database = Path(main[0]).resolve()

        integration_database = (
            Path.home()
            / "elderberry-recovery-integration"
            / "runtime"
            / "integration-recovery.db"
        )

        if database == integration_database:
            if os.environ.get(
                "ELDERBERRY_OPERATIONAL_TRUST_ENABLED"
            ) != "true":
                raise PermissionError(
                    "Operational validation disabled"
                )

            if os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true":
                raise PermissionError(
                    "Automatic recovery disabled"
                )

            from app.db.postgres_trust_repository import (
                PostgresTrustRepository,
            )

            PostgresTrustRepository(
                connection=connection,
                process_lock=process_lock,
            )._guard()

        elif (
            Path("/tmp") not in database.parents
            or not any(
                part.startswith("pytest-")
                for part in database.parts
            )
        ):
            raise PermissionError(
                "Isolated validation runtime required"
            )

        result = self.evaluate_live_candidate()

        result["state_transition"] = None

        candidate = result["selection"].candidate

        if candidate is None:
            return result

        if result["reason"] != (
            "LIVE_SAFETY_PREREQUISITES_UNSATISFIED"
        ):
            return result

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise RuntimeError(
                "Automatic recovery disabled"
            )

        process_lock.assert_owned()

        current = self.select()

        if current.candidate != candidate:
            raise RuntimeError(
                "Recovery candidate changed"
            )

        # Initial validation must not take ownership
        # of an existing execution attempt.
        existing = connection.execute(
            """
            SELECT COUNT(*)
            FROM main.recovery_execution_operations
            WHERE event_id = ?
            """,
            (candidate.event_id,),
        ).fetchone()[0]

        if existing != 0:
            raise RuntimeError(
                "Existing execution requires reconciliation"
            )

        observed = result["evidence"]

        if (
            observed is None
            or observed.incident_id != candidate.incident_id
        ):
            raise RuntimeError(
                "Evidence context mismatch"
            )

        failures = []

        for name in (
            "recovery_site",
            "replication",
            "standby_readiness",
        ):

            item = getattr(observed, name)

            status = getattr(
                item.status,
                "value",
                item.status,
            )

            if status != "PASS":
                failures.append(
                    name + "=" + str(status)
                )

        if not failures:
            raise RuntimeError(
                "Missing validation failure"
            )

        reason = (
            "LIVE_SAFETY_PREREQUISITES_UNSATISFIED: "
            + ", ".join(failures)
        )

        repository = RecoveryOrchestrationRepository(
            connection=connection,
            process_lock=process_lock,
        )

        updated = repository.transition_owned(
            event_id=candidate.event_id,
            incident_id=candidate.incident_id,
            attempt_id=str(uuid4()),
            lock_acquired_at=candidate.lock_acquired_at,
            expected_status=RecoveryStatus.VALIDATING,
            new_status=RecoveryStatus.HOLD,
            reason=reason,
        )

        process_lock.assert_owned()

        result["state_transition"] = updated

        return result


    def revalidate_fencing_candidate(self, *, candidate):
        """Revalidate the current candidate without granting dispatch."""

        from app.services.pre_execution_revalidation import (
            RevalidationPhase,
            revalidate_before_execution,
        )

        from app.services.live_infrastructure_provider import (
            build_live_provider,
        )

        self._process_lock.assert_owned()

        if self._connection.in_transaction:
            raise RuntimeError(
                "Unexpected active transaction"
            )

        current = self.select().candidate

        if current is None or current != candidate:
            raise PermissionError(
                "Recovery candidate changed"
            )

        result = revalidate_before_execution(
            event_id=candidate.event_id,
            incident_id=candidate.incident_id,
            phase=RevalidationPhase.BEFORE_FENCING,
            provider=build_live_provider(),
            connection=self._connection,
            expected_lock_acquired_at=(
                candidate.lock_acquired_at
            ),
        )

        self._process_lock.assert_owned()

        if self._connection.in_transaction:
            raise RuntimeError(
                "Unexpected active transaction"
            )

        current = self.select().candidate

        if current is None or current != candidate:
            raise PermissionError(
                "Recovery candidate changed during revalidation"
            )

        return result





    def verify_live_followup_stage(
        self, *,
        request,
        stage_service,
        verifier,
        execution=None,
        expected_system_identifier=None,
    ):
        import os

        self._process_lock.assert_owned()

        if (
            os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true"
            or os.environ.get(
                "ELDERBERRY_AUTO_EXECUTION_ENABLED"
            ) != "true"
        ):
            raise PermissionError(
                "LIVE_RECOVERY_EXECUTION_DISABLED"
            )

        route = self._resolve_live_recovery_stage(
            stage_service=stage_service,
            request=request,
        )

        if route["action"] != "INDEPENDENT_VERIFICATION_REQUIRED":
            raise PermissionError(
                "LIVE_VERIFICATION_STATE_MISMATCH"
            )

        self._process_lock.assert_owned()

        if route["stage"] == "CNPG_PROMOTION":
            from app.services.cnpg_runtime_backend import (
                CNPGRuntimeBackend,
            )

            backend = CNPGRuntimeBackend(
                connection=self._connection,
                process_lock=self._process_lock,
            )

            result = backend.verify_submission(
                request=request,
                stage_service=stage_service,
                verifier=verifier,
            )

        elif route["stage"] == "POSTGRES_WRITE":
            result = self.verify_postgres_stage(
                request=request,
                stage_service=stage_service,
                verifier=verifier,
                expected_system_identifier=(
                    expected_system_identifier
                ),
            )

        elif route["stage"] == "CLOUDFLARE_DNS":
            result = self.verify_cloudflare_stage(
                request=request,
                stage_service=stage_service,
                execution=execution,
                verifier=verifier,
            )

        else:
            raise PermissionError(
                "DEDICATED_VERIFICATION_PATH_REQUIRED"
            )

        self._process_lock.assert_owned()

        operation = stage_service._operation(request)

        history = stage_service._history(
            operation,
            include_current=True,
        )

        stage_service._assert_active(
            operation, history
        )

        from app.models.recovery_execution_journal import (
            JournalStatus,
        )

        if (
            operation.operation_id != route["operation_id"]
            or operation.stage.value != route["stage"]
            or history[-1].status is not JournalStatus.VERIFIED
            or history[-1].revision != 3
        ):
            raise RuntimeError(
                "LIVE_VERIFICATION_NOT_DURABLY_CONFIRMED"
            )

        self._process_lock.assert_owned()

        return result

    def hold_live_followup_stage(
        self, *, request, stage_service
    ):
        import os

        self._process_lock.assert_owned()

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise PermissionError(
                "LIVE_RECOVERY_EXECUTION_DISABLED"
            )

        route = self._resolve_live_recovery_stage(
            stage_service=stage_service,
            request=request,
        )

        if route["journal_status"] == "VERIFIED":
            raise PermissionError(
                "VERIFIED_STAGE_CANNOT_BE_INTERRUPTED"
            )

        self._process_lock.assert_owned()

        state = stage_service.interrupt_stage(
            request=request,
            reason="LIVE_STAGE_INTERRUPTED_REVIEW_REQUIRED",
        )

        self._process_lock.assert_owned()

        return {
            "state": state,
            "retry_authorized": False,
            "next_stage_authorized": False,
            "finalization_authorized": False,
            "lock_release_authorized": False,
        }


    def dispatch_live_followup_stage(
        self, *,
        request,
        stage_service,
        safety_service,
        authorization,
        probe=None,
    ):
        """Dispatch only a fresh, journal-bound followup stage."""
        import os

        from app.services.recovery_stage_execution import (
            STAGE_ORDER,
        )

        self._process_lock.assert_owned()

        if (
            os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true"
            or os.environ.get(
                "ELDERBERRY_AUTO_EXECUTION_ENABLED"
            ) != "true"
        ):
            raise PermissionError(
                "LIVE_RECOVERY_EXECUTION_DISABLED"
            )

        route = self._resolve_live_recovery_stage(
            stage_service=stage_service,
            request=request,
        )

        if route["action"] != "PREPARE_STAGE":
            raise PermissionError(
                "LIVE_STAGE_NOT_FRESH_INTENT"
            )

        operation = stage_service._operation(request)

        history = stage_service._history(
            operation,
            include_current=True,
        )

        stage_service._assert_active(
            operation, history
        )

        if (
            operation.operation_id != route["operation_id"]
            or operation.stage.value != route["stage"]
        ):
            raise PermissionError(
                "LIVE_STAGE_IDENTITY_CHANGED"
            )

        index = STAGE_ORDER.index(operation.stage)

        if index == 0:
            raise PermissionError(
                "PRIMARY_FENCING_DEDICATED_PATH_REQUIRED"
            )

        self._process_lock.assert_owned()

        if index == 4:
            return self.execute_external_service_verified_session(
                request=request,
                authorization=authorization,
                probe=probe,
            )

        methods = {
            1: self.execute_cnpg_stage,
            2: self.execute_postgres_stage,
            3: self.execute_cloudflare_stage,
        }

        return methods[index](
            request=request,
            stage_service=stage_service,
            safety_service=safety_service,
            authorization=authorization,
        )



    def advance_verified_live_stage(
        self, *,
        request,
        stage_service,
        next_request=None,
        external_safety_config=None,
    ):
        """Advance only from a durably verified stage."""
        import os
        from datetime import datetime, timezone

        from app.models.recovery import RecoveryStatus
        from app.models.recovery_execution_journal import (
            JournalEntry,
            JournalStatus,
        )
        from app.services.recovery_stage_execution import (
            STAGE_ORDER,
        )

        self._process_lock.assert_owned()

        if (
            os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true"
            or os.environ.get(
                "ELDERBERRY_AUTO_EXECUTION_ENABLED"
            ) != "true"
        ):
            raise PermissionError(
                "LIVE_RECOVERY_EXECUTION_DISABLED"
            )

        route = self._resolve_live_recovery_stage(
            stage_service=stage_service,
            request=request,
        )

        if route["journal_status"] != "VERIFIED":
            raise PermissionError(
                "LIVE_STAGE_NOT_VERIFIED"
            )

        operation = stage_service._operation(request)

        history = stage_service._history(
            operation,
            include_current=True,
        )

        stage_service._assert_active(
            operation, history
        )

        index = STAGE_ORDER.index(operation.stage)

        if history and (
            history[0].status is JournalStatus.MANUAL_ATTESTED
        ):
            from app.services.recovery_predecessor_status import (
                load_completed_predecessor,
            )

            load_completed_predecessor(
                connection=self._connection,
                process_lock=self._process_lock,
                entry=history[0],
            )

            self._process_lock.assert_owned()

        if (
            len(history) != index + 1
            or tuple(
                entry.operation.stage
                for entry in history
            ) != STAGE_ORDER[:index + 1]
            or any(
                not (
                    (
                        entry.status is JournalStatus.VERIFIED
                        and entry.revision == 3
                    )
                    or (
                        position == 0
                        and position < len(history) - 1
                        and entry.status
                            is JournalStatus.MANUAL_ATTESTED
                        and entry.revision == 1
                    )
                )
                for position, entry in enumerate(history)
            )
            or history[-1].operation != operation
        ):
            raise RuntimeError(
                "LIVE_VERIFIED_HISTORY_MISMATCH"
            )

        finalization_values = {}

        if index == 4:
            from app.services.external_service_safety import (
                ExternalServiceSafetyConfig,
            )

            if type(external_safety_config) is not ExternalServiceSafetyConfig:
                raise PermissionError(
                    "LIVE_FINALIZATION_TRUST_CONFIG_REQUIRED"
                )

            if external_safety_config.target != request.target:
                raise PermissionError(
                    "LIVE_FINALIZATION_TARGET_MISMATCH"
                )

            finalization_values = {
                "expected_external_provider":
                    external_safety_config.probe_provider,
                "expected_external_verifier":
                    external_safety_config.service_verifier,
            }

        elif external_safety_config is not None:
            raise ValueError(
                "External trust config is final-stage only"
            )

        if index == 4:
            if next_request is not None:
                raise ValueError(
                    "Final stage cannot have a successor"
                )

        else:
            if next_request is None:
                raise ValueError(
                    "Next stage request required"
                )

            successor = stage_service._operation(
                next_request
            )

            if (
                successor.stage != STAGE_ORDER[index + 1]
                or successor.event_id != operation.event_id
                or successor.incident_id != operation.incident_id
                or successor.attempt_id != operation.attempt_id
                or successor.lock_acquired_at
                    != operation.lock_acquired_at
                or successor.predecessor_operation_ids
                    != tuple(
                        entry.operation.operation_id
                        for entry in history
                    )
                or successor.operation_id in {
                    entry.operation.operation_id
                    for entry in history
                }
            ):
                raise PermissionError(
                    "LIVE_SUCCESSOR_CONTEXT_MISMATCH"
                )

            stage_service._assert_fresh(successor)

        # Preserve the existing persistent fencing boundary.
        self._assert_external_service_live_interlock(
            request=request,
        )

        transitions = {
            0: (
                RecoveryStatus.VALIDATING,
                RecoveryStatus.RECOVERING,
            ),
            3: (
                RecoveryStatus.RECOVERING,
                RecoveryStatus.VERIFYING,
            ),
            4: (
                RecoveryStatus.VERIFYING,
                RecoveryStatus.COMPLETED,
            ),
        }

        state = None
        entry = None
        successor_values = {}

        if index in (0, 3):
            from app.services.recovery_execution_journal import (
                restore_journal_request,
            )

            stage_service._assert_fresh(successor)

            request_json = next_request.model_dump_json()

            restored = restore_journal_request(
                operation=successor,
                request_json=request_json,
            )

            if restored != next_request:
                raise RuntimeError(
                    "LIVE_SUCCESSOR_REQUEST_MISMATCH"
                )

            entry = JournalEntry(
                operation=successor,
                status=JournalStatus.INTENT_RECORDED,
                revision=0,
                recorded_at=datetime.now(timezone.utc),
                reason="LIVE_STAGE_SUCCESSOR_INTENT",
            )

            successor_values = {
                "successor_entry": entry,
                "successor_request_json": request_json,
            }

            stage_service._assert_fresh(successor)


        self._process_lock.assert_owned()

        if index in transitions:
            expected, target = transitions[index]

            state = stage_service._states.transition_owned(
                event_id=operation.event_id,
                incident_id=operation.incident_id,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                expected_status=expected,
                new_status=target,
                reason="LIVE_STAGE_INDEPENDENTLY_VERIFIED",
                **finalization_values,
                **successor_values,
            )

            if state.status is not target:
                raise RuntimeError(
                    "LIVE_STATE_TRANSITION_MISMATCH"
                )

        if index == 4:
            return {
                "state": state,
                "next_intent": None,
                "completed": True,
                "retry_authorized": False,
            }

        self._process_lock.assert_owned()

        if index in (0, 3):
            persisted = stage_service._repository.get_latest(
                successor.operation_id
            )

            if persisted != entry:
                raise RuntimeError(
                    "LIVE_ATOMIC_SUCCESSOR_READBACK_MISMATCH"
                )

            entry = persisted

        else:
            entry = stage_service.record_intent(
                request=next_request,
            )

        if (
            entry.operation != successor
            or entry.status is not JournalStatus.INTENT_RECORDED
            or entry.revision != 0
        ):
            raise RuntimeError(
                "LIVE_SUCCESSOR_INTENT_MISMATCH"
            )

        self._process_lock.assert_owned()

        return {
            "state": state,
            "next_intent": entry,
            "completed": False,
            "retry_authorized": False,
        }




    def run_verified_successor_cycle(
        self,
        *,
        request,
        stage_service,
        target_fields=None,
        external_safety_config=None,
    ):
        """Connect durable successor construction and advancement."""

        import os

        from app.models.recovery_execution_journal import (
            JournalStatus,
            STAGE_ORDER,
        )

        from app.services.recovery_request_factory import (
            build_successor_request,
        )

        self._process_lock.assert_owned()

        if (
            os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true"
            or os.environ.get(
                "ELDERBERRY_AUTO_EXECUTION_ENABLED"
            ) != "true"
        ):
            raise PermissionError(
                "LIVE_RECOVERY_EXECUTION_DISABLED"
            )

        route = self._resolve_live_recovery_stage(
            stage_service=stage_service,
            request=request,
        )

        if route["journal_status"] != "VERIFIED":
            raise PermissionError(
                "LIVE_STAGE_NOT_VERIFIED"
            )

        operation = stage_service._operation(request)

        history = stage_service._history(
            operation,
            include_current=True,
        )

        stage_service._assert_active(
            operation, history
        )

        index = STAGE_ORDER.index(operation.stage)

        if history and (
            history[0].status is JournalStatus.MANUAL_ATTESTED
        ):
            from app.services.recovery_predecessor_status import (
                load_completed_predecessor,
            )

            load_completed_predecessor(
                connection=self._connection,
                process_lock=self._process_lock,
                entry=history[0],
            )

            self._process_lock.assert_owned()

        if (
            len(history) != index + 1
            or any(
                not (
                    (
                        entry.status is JournalStatus.VERIFIED
                        and entry.revision == 3
                    )
                    or (
                        position == 0
                        and position < len(history) - 1
                        and entry.status
                            is JournalStatus.MANUAL_ATTESTED
                        and entry.revision == 1
                    )
                )
                for position, entry in enumerate(history)
            )
        ):
            raise PermissionError(
                "LIVE_VERIFIED_HISTORY_REQUIRED"
            )

        # Do not construct or persist successor requests
        # while the persistent fencing boundary is closed.
        self._assert_external_service_live_interlock(
            request=request,
        )

        if index == len(STAGE_ORDER) - 1:
            if target_fields is not None:
                raise ValueError(
                    "Final stage has no successor target"
                )

            successor = None

        else:
            successor = build_successor_request(
                stage_service=stage_service,
                current_request=request,
                target_fields=target_fields,
            )

        self._process_lock.assert_owned()

        return self.run_live_stage_cycle(
            request=request,
            stage_service=stage_service,
            next_request=successor,
            external_safety_config=external_safety_config,
        )


    def run_live_stage_cycle(
        self, *,
        request,
        stage_service,
        safety_service=None,
        authorization=None,
        verifier=None,
        execution=None,
        expected_system_identifier=None,
        probe=None,
        next_request=None,
        external_safety_config=None,
    ):
        """Process one durable stage action without automatic retry."""
        import os

        self._process_lock.assert_owned()

        if (
            os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true"
            or os.environ.get(
                "ELDERBERRY_AUTO_EXECUTION_ENABLED"
            ) != "true"
        ):
            raise PermissionError(
                "LIVE_RECOVERY_EXECUTION_DISABLED"
            )

        route = self._resolve_live_recovery_stage(
            stage_service=stage_service,
            request=request,
        )

        action = route["action"]

        self._process_lock.assert_owned()

        if action == "PREPARE_STAGE":
            result = self.dispatch_live_followup_stage(
                request=request,
                stage_service=stage_service,
                safety_service=safety_service,
                authorization=authorization,
                probe=probe,
            )

        elif action == "INDEPENDENT_VERIFICATION_REQUIRED":
            result = self.verify_live_followup_stage(
                request=request,
                stage_service=stage_service,
                verifier=verifier,
                execution=execution,
                expected_system_identifier=(
                    expected_system_identifier
                ),
            )

        elif action in (
            "NEXT_STAGE_REVIEW_REQUIRED",
            "FINALIZATION_REVIEW_REQUIRED",
        ):
            result = self.advance_verified_live_stage(
                request=request,
                stage_service=stage_service,
                next_request=next_request,
                external_safety_config=external_safety_config,
            )

        elif action == "HOLD_REVIEW_REQUIRED":
            result = self.hold_live_followup_stage(
                request=request,
                stage_service=stage_service,
            )

        else:
            raise RuntimeError(
                "UNKNOWN_LIVE_STAGE_ACTION"
            )

        self._process_lock.assert_owned()

        return {
            "operation_id": route["operation_id"],
            "stage": route["stage"],
            "processed_action": action,
            "result": result,
            "automatic_retry_authorized": False,
        }


    def _resolve_live_recovery_stage(
        self, *, stage_service, request
    ):
        """Resolve the current stage from durable journal state.

        This decision does not grant execution authority.
        """
        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
            STAGE_ORDER,
        )
        from app.models.recovery_execution_journal import (
            JournalStatus,
        )

        self._process_lock.assert_owned()

        if type(stage_service) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage execution service")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock is not self._process_lock
        ):
            raise PermissionError("Recovery execution context mismatch")

        operation = stage_service._operation(request)

        history = stage_service._history(
            operation,
            include_current=True,
        )

        stage_service._assert_active(operation, history)

        current = history[-1]
        index = STAGE_ORDER.index(operation.stage)

        if current.status is JournalStatus.INTENT_RECORDED:
            action = "PREPARE_STAGE"

        elif current.status is JournalStatus.RESULT_RECORDED:
            action = "INDEPENDENT_VERIFICATION_REQUIRED"

        elif current.status is JournalStatus.VERIFIED:
            action = (
                "FINALIZATION_REVIEW_REQUIRED"
                if index == len(STAGE_ORDER) - 1
                else "NEXT_STAGE_REVIEW_REQUIRED"
            )

        else:
            action = "HOLD_REVIEW_REQUIRED"

        self._process_lock.assert_owned()

        return {
            "stage": operation.stage.value,
            "operation_id": operation.operation_id,
            "journal_status": current.status.value,
            "action": action,
            "next_stage": (
                STAGE_ORDER[index + 1].value
                if (
                    current.status is JournalStatus.VERIFIED
                    and index + 1 < len(STAGE_ORDER)
                )
                else None
            ),
            "execution_authorized": False,
            "next_stage_authorized": False,
            "finalization_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }


    def run_live_validation(self):
        """Run initial validation and fencing-stage revalidation."""

        from app.services.pre_execution_revalidation import (
            RevalidationStatus,
        )

        self._process_lock.assert_owned()

        initial_candidate = self.select().candidate

        result = self.run_initial_live_validation()

        if any(
            result[name] is not False
            for name in (
                "dispatch_authorized",
                "promotion_authorized",
                "lock_release_authorized",
            )
        ):
            raise RuntimeError(
                "Unexpected initial execution authority"
            )

        result = dict(result)

        result["stage_revalidation"] = None

        if not result.get("prerequisites_satisfied", False):
            return result

        candidate = self.select().candidate

        if (
            initial_candidate is None
            or candidate != initial_candidate
        ):
            result["reason"] = "RECOVERY_CANDIDATE_CHANGED"
            result["prerequisites_satisfied"] = False
            return result

        gate = self.revalidate_fencing_candidate(
            candidate=candidate,
        )

        result["stage_revalidation"] = gate

        if gate.status != RevalidationStatus.PASSED:

            import os
            from uuid import uuid4

            from app.models.recovery import RecoveryStatus
            from app.db.recovery_orchestration_repository import (
                RecoveryOrchestrationRepository,
            )

            result["reason"] = "FENCING_STAGE_REVALIDATION_BLOCKED"
            result["prerequisites_satisfied"] = False

            self._process_lock.assert_owned()

            if os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true":
                raise PermissionError(
                    "Automatic recovery disabled"
                )

            if self.select().candidate != candidate:
                raise PermissionError(
                    "Recovery candidate changed"
                )

            if self._connection.in_transaction:
                raise RuntimeError(
                    "Idle connection required"
                )

            existing = self._connection.execute(
                """
                SELECT COUNT(*)
                FROM main.recovery_execution_operations
                WHERE event_id = ?
                """,
                (candidate.event_id,),
            ).fetchone()[0]

            if existing:
                raise RuntimeError(
                    "Existing execution requires reconciliation"
                )

            repository = RecoveryOrchestrationRepository(
                connection=self._connection,
                process_lock=self._process_lock,
            )

            result["state_transition"] = repository.transition_owned(
                event_id=candidate.event_id,
                incident_id=candidate.incident_id,
                attempt_id=str(uuid4()),
                lock_acquired_at=candidate.lock_acquired_at,
                expected_status=RecoveryStatus.VALIDATING,
                new_status=RecoveryStatus.HOLD,
                reason=(
                    "FENCING_STAGE_REVALIDATION_BLOCKED: "
                    + str(gate.reason)[:500]
                ),
            )

            self._process_lock.assert_owned()

        else:

            result["reason"] = "FENCING_STAGE_REVALIDATED_NO_DISPATCH"

        return result


    def prepare_fencing_stage(
        self,
        *,
        candidate,
        configured_target_id,
        safety_service,
        baseline_id=None,
        cluster_uid=None,
        database_target_id=None,
        onprem=None,
        max_baseline_age_seconds=None,
    ):
        """Connect existing intent and dispatch preparation.

        Isolated runtime only. No infrastructure mutation.
        """

        import os
        from pathlib import Path
        from uuid import uuid4
        from datetime import datetime, timezone

        from app.models.primary_fencing import FencingRequest

        from app.db.recovery_execution_journal_repository import (
            RecoveryExecutionJournalRepository,
        )

        from app.services.recovery_execution_journal import (
            restore_journal_request,
        )

        from app.services.postgres_prefencing_intent import (
            PreFencingIntentService,
        )

        from app.services.postgres_prefencing_failure import (
            PreFencingFailureHandler,
        )
        from app.models.recovery_execution_journal import JournalStatus

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        from app.services.recovery_stage_safety import (
            RecoveryStageSafetyService,
        )

        from app.core.recovery_execution_authorization import (
            RecoveryExecutionAuthorization,
        )

        from app.services.pre_execution_revalidation import (
            RevalidationStatus,
        )

        connection = self._connection
        lock = self._process_lock

        lock.assert_owned()

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise PermissionError("Automatic recovery disabled")

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

        main = next(
            row[2] for row in connection.execute(
                "PRAGMA database_list"
            )
            if row[1] == "main"
        )

        database = Path(main).resolve()

        if (
            not main
            or database.parent.parent != Path("/tmp")
            or not database.parent.name.startswith(
                "pytest-elderberry-"
            )
            or database.name != "recovery.sqlite3"
        ):
            raise PermissionError(
                "Isolated fencing runtime required"
            )

        if type(candidate) is not AutomaticRecoveryCandidate:
            raise TypeError("Invalid recovery candidate")

        if type(safety_service) is not RecoveryStageSafetyService:
            raise TypeError("Invalid stage safety service")

        if (
            safety_service._connection is not connection
            or safety_service._process_lock is not lock
            or safety_service._lock_acquired_at
                != candidate.lock_acquired_at
            or safety_service._fencing_target
                != configured_target_id
        ):
            raise RuntimeError("Stage safety context mismatch")

        existing = connection.execute(
            """
            SELECT COUNT(*)
            FROM main.recovery_execution_operations
            WHERE event_id = ?
            """,
            (candidate.event_id,),
        ).fetchone()[0]

        if existing:
            raise RuntimeError(
                "Existing execution requires reconciliation"
            )

        if self.select().candidate != candidate:
            raise RuntimeError("Recovery candidate changed")

        gate = self.revalidate_fencing_candidate(
            candidate=candidate,
        )

        result = {
            "reason": "FENCING_STAGE_SAFETY_BLOCKED",
            "gate": gate,
            "request": None,
            "intent": None,
            "assessment": None,
            "dispatch": None,
            "stage_service": None,
            "dispatch_authorized": False,
            "promotion_authorized": False,
            "lock_release_authorized": False,
        }

        if gate.status is not RevalidationStatus.PASSED:
            return result

        lock.assert_owned()

        if self.select().candidate != candidate:
            raise RuntimeError("Recovery candidate changed")

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise PermissionError("Automatic recovery disabled")

        operation_id = str(uuid4())
        attempt_id = str(uuid4())

        journal = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        failure = PreFencingFailureHandler(
            connection=connection,
            process_lock=lock,
        )

        try:
            if os.environ.get(
                "ELDERBERRY_AUTO_EXECUTION_ENABLED"
            ) != "true":
                raise PermissionError(
                    "Automatic execution disabled"
                )

            if baseline_id is None:
                from app.services.postgres_lineage_selection import (
                    select_lineage_baseline,
                )

                rows = connection.execute(
                    '''
                    SELECT e.detected_at,
                           d.detected_at,
                           d.received_at
                    FROM main.recovery_events AS e
                    JOIN main.diagnosis_event_history AS d
                      ON d.recovery_event_id = e.event_id
                     AND d.incident_id = e.incident_id
                    WHERE e.event_id = ?
                      AND e.incident_id = ?
                      AND e.incident_status = 'OPEN'
                      AND d.status = 'firing'
                    ''',
                    (
                        candidate.event_id,
                        candidate.incident_id,
                    ),
                ).fetchall()

                if len(rows) != 1:
                    raise PermissionError(
                        "AMBIGUOUS_LINEAGE_INCIDENT_TIMESTAMPS"
                    )

                def parse_timestamp(value, *, received=False):
                    if not isinstance(value, str):
                        raise PermissionError(
                            "INVALID_LINEAGE_TIMESTAMP"
                        )

                    parsed = datetime.fromisoformat(
                        value.replace("Z", "+00:00")
                    )

                    if parsed.tzinfo is None:
                        if not received:
                            raise PermissionError(
                                "NAIVE_DETECTION_TIMESTAMP"
                            )

                        parsed = parsed.replace(
                            tzinfo=timezone.utc
                        )

                    return parsed.astimezone(timezone.utc)

                detected = parse_timestamp(rows[0][0])
                diagnosis_detected = parse_timestamp(rows[0][1])
                received = parse_timestamp(
                    rows[0][2], received=True
                )

                if detected != diagnosis_detected:
                    raise PermissionError(
                        "LINEAGE_DETECTION_TIMESTAMP_MISMATCH"
                    )

                baseline = select_lineage_baseline(
                    connection=connection,
                    process_lock=lock,
                    fencing_target_id=configured_target_id,
                    cluster_uid=cluster_uid,
                    database_target_id=database_target_id,
                    detected_at=detected,
                    received_at=received,
                    lock_acquired_at=candidate.lock_acquired_at,
                    max_baseline_age_seconds=(
                        max_baseline_age_seconds
                    ),
                )

                baseline_id = baseline.baseline_id

                lock.assert_owned()

                if self.select().candidate != candidate:
                    raise PermissionError(
                        "LINEAGE_RECOVERY_CANDIDATE_CHANGED"
                    )

            service = PreFencingIntentService(
                connection=connection,
                process_lock=lock,
                max_baseline_age_seconds=(
                    max_baseline_age_seconds
                ),
            )

            intent = service.record_intent(
                event_id=candidate.event_id,
                incident_id=candidate.incident_id,
                lock_acquired_at=(
                    candidate.lock_acquired_at
                ),
                baseline_id=baseline_id,
                fencing_target_id=configured_target_id,
                cluster_uid=cluster_uid,
                database_target_id=database_target_id,
                onprem=onprem,
                operation_id=operation_id,
                attempt_id=attempt_id,
            )

            if (
                intent.status
                    is not JournalStatus.INTENT_RECORDED
                or intent.revision != 0
                or intent.operation.operation_id
                    != operation_id
                or intent.operation.attempt_id
                    != attempt_id
            ):
                raise RuntimeError(
                    "Unexpected atomic fencing intent"
                )

            operation, payload = (
                journal.load_durable_request(
                    operation_id=operation_id,
                )
            )

            if operation != intent.operation:
                raise RuntimeError(
                    "Durable operation mismatch"
                )

            request = restore_journal_request(
                operation=operation,
                request_json=payload,
            )

            if (
                type(request) is not FencingRequest
                or request.event_id != candidate.event_id
                or request.incident_id != candidate.incident_id
                or request.target_id != configured_target_id
                or journal.get_latest(operation_id) != intent
            ):
                raise RuntimeError(
                    "Durable fencing request mismatch"
                )

            lock.assert_owned()

            if (
                os.environ.get(
                    "ELDERBERRY_AUTO_RECOVERY_ENABLED"
                ) != "true"
                or os.environ.get(
                    "ELDERBERRY_AUTO_EXECUTION_ENABLED"
                ) != "true"
            ):
                raise PermissionError(
                    "Automatic execution policy changed"
                )

        except Exception:
            lock.assert_owned()

            if connection.in_transaction:
                raise RuntimeError(
                    "Uncertain transaction requires review"
                )

            latest = journal.get_latest(operation_id)

            if latest is not None:
                operation, payload = (
                    journal.load_durable_request(
                        operation_id=operation_id,
                    )
                )

                if (
                    operation != latest.operation
                    or operation.attempt_id != attempt_id
                    or operation.event_id != candidate.event_id
                    or operation.incident_id
                        != candidate.incident_id
                    or operation.lock_acquired_at
                        != candidate.lock_acquired_at
                ):
                    raise RuntimeError(
                        "Conflicting durable execution"
                    )

                request = restore_journal_request(
                    operation=operation,
                    request_json=payload,
                )

            else:
                if journal.list_locked_operations():
                    raise RuntimeError(
                        "Existing execution requires review"
                    )

                request = FencingRequest(
                    event_id=candidate.event_id,
                    incident_id=candidate.incident_id,
                    operation_id=operation_id,
                    target_id=configured_target_id,
                    requested_at=datetime.now(timezone.utc),
                )

            failure.hold(
                request=request,
                attempt_id=attempt_id,
                lock_acquired_at=(
                    candidate.lock_acquired_at
                ),
                reason=(
                    "POSTGRES_PREFENCING_TRUST_REVIEW_REQUIRED"
                ),
            )

            result.update(
                reason=(
                    "POSTGRES_PREFENCING_TRUST_REVIEW_REQUIRED"
                ),
                request=request,
            )

            return result

        stage = RecoveryStageExecutionService(
            connection=connection,
            process_lock=lock,
            attempt_id=attempt_id,
            lock_acquired_at=candidate.lock_acquired_at,
        )

        result.update(
            reason="FENCING_ATOMIC_INTENT_PREPARED_NO_DISPATCH",
            request=request,
            intent=intent,
            stage_service=stage,
        )

        lock.assert_owned()

        return result


    def execute_approved_fencing_stage(
        self,
        *,
        prepared,
        session,
        mutation_client,
        approval_path,
    ):
        """Connect a fresh prepared stage to approved AWS submission.

        Existing submission guard and approval checks remain mandatory.
        """

        import os
        from pathlib import Path

        from app.models.primary_fencing import FencingRequest
        from app.models.recovery_execution_journal import JournalStatus

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        from app.services.aws_fencing_plan import (
            build_live_fencing_plan,
        )

        from app.services.aws_fencing_mutation_client import (
            AWSFencingMutationClient,
        )

        connection = self._connection
        lock = self._process_lock

        lock.assert_owned()

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise PermissionError("Automatic recovery disabled")

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

        main = next(
            row[2] for row in connection.execute(
                "PRAGMA database_list"
            )
            if row[1] == "main"
        )

        database = Path(main).resolve()

        if (
            not main
            or database.parent.parent != Path("/tmp")
            or not database.parent.name.startswith(
                "pytest-elderberry-"
            )
            or database.name != "recovery.sqlite3"
        ):
            raise PermissionError(
                "Isolated execution runtime required"
            )

        if type(prepared) is not dict:
            raise TypeError("Invalid prepared stage")

        if prepared.get("reason") != (
            "FENCING_DISPATCH_PREPARED_NO_SUBMISSION"
        ):
            raise PermissionError("Prepared dispatch required")

        request = prepared.get("request")
        dispatch = prepared.get("dispatch")
        stage = prepared.get("stage_service")

        if type(request) is not FencingRequest:
            raise TypeError("Invalid fencing request")

        if type(stage) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage service")

        if (
            stage._connection is not connection
            or stage._process_lock is not lock
        ):
            raise RuntimeError("Execution context mismatch")

        if (
            dispatch is None
            or dispatch.status is not JournalStatus.DISPATCHING
            or dispatch.revision != 1
        ):
            raise PermissionError("Fresh dispatch required")

        stage.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        try:
            if type(mutation_client) is not AWSFencingMutationClient:
                raise TypeError("Invalid AWS mutation client")

            if approval_path is None:
                raise PermissionError("Explicit approval required")

            approval = Path(approval_path)

            if (
                not approval.is_absolute()
                or approval.is_symlink()
                or not approval.is_file()
            ):
                raise PermissionError("Approval file unavailable")

            plan = build_live_fencing_plan(
                request=request,
                session=session,
            )

            stage.assert_dispatch_context(
                request=request,
                dispatch=dispatch,
            )

        except Exception:
            stage.interrupt_stage(
                request=request,
                reason="AWS_SUBMISSION_PREPARATION_INTERRUPTED",
            )
            raise

        lock.assert_owned()

        # Never retry an uncertain AWS mutation here.
        return self.submit_approved_aws_fencing(
            request=request,
            plan=plan,
            dispatch=dispatch,
            stage_service=stage,
            mutation_client=mutation_client,
            approval_path=approval,
        )


    def prepare_followup_stage(
        self,
        *,
        request,
        stage_service,
        safety_service,
        authorization,
    ):
        """Prepare a follow-up mutation using durable evidence.

        This method never invokes an infrastructure backend.
        """

        import os

        from app.core.recovery_runtime_database import (
            validate_execution_database,
        )
        from app.models.recovery_execution_journal import (
            STAGE_ORDER,
            JournalStatus,
        )
        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )
        from app.db.recovery_stage_evidence_repository import (
            RecoveryStageEvidenceRepository,
        )

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise PermissionError(
                "Automatic recovery disabled"
            )

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()

        validate_execution_database(
            connection=connection,
            process_lock=process_lock,
        )

        if connection.in_transaction:
            raise RuntimeError(
                "Idle connection required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError(
                "Foreign keys required"
            )

        if type(stage_service) is not (
            RecoveryStageExecutionService
        ):
            raise TypeError(
                "Invalid stage execution service"
            )

        if (
            stage_service._connection is not connection
            or stage_service._process_lock is not process_lock
        ):
            raise PermissionError(
                "Stage execution context mismatch"
            )

        operation = stage_service._operation(request)

        if operation.stage not in STAGE_ORDER[1:4]:
            raise PermissionError(
                "Unsupported follow-up mutation stage"
            )

        stage_index = STAGE_ORDER.index(
            operation.stage
        )

        history = stage_service._history(
            operation,
            include_current=True,
        )

        if len(history) != stage_index + 1:
            raise RuntimeError(
                "Incomplete stage history"
            )

        intent = history[-1]

        if (
            intent.operation != operation
            or intent.status is not
                JournalStatus.INTENT_RECORDED
            or intent.revision != 0
        ):
            raise PermissionError(
                "Fresh follow-up intent required"
            )

        stage_service._assert_active(
            operation,
            history,
        )

        predecessors = history[:-1]

        repository = RecoveryStageEvidenceRepository(
            connection=connection,
            process_lock=process_lock,
        )

        evidence = []

        for index, entry in enumerate(predecessors):

            if (
                entry.operation.stage != STAGE_ORDER[index]
                or not (
                    entry.status is JournalStatus.VERIFIED
                    or (
                        index == 0
                        and entry.status
                            is JournalStatus.MANUAL_ATTESTED
                        and entry.revision == 1
                    )
                )
                or entry.operation.event_id
                    != operation.event_id
                or entry.operation.incident_id
                    != operation.incident_id
                or entry.operation.attempt_id
                    != operation.attempt_id
                or entry.operation.lock_acquired_at
                    != operation.lock_acquired_at
            ):
                raise PermissionError(
                    "Unverified predecessor stage"
                )

            item = repository.load(
                entry.operation.operation_id
            )

            if item is None:
                raise PermissionError(
                    "Durable predecessor evidence missing"
                )

            evidence.append(item)

        evidence = repository.assert_durable_predecessors(
            predecessors=predecessors,
            evidence=tuple(evidence),
        )

        process_lock.assert_owned()

        confirmed = stage_service._history(
            operation,
            include_current=True,
        )

        if confirmed != history:
            raise RuntimeError(
                "Stage history changed"
            )

        stage_service._assert_active(
            operation,
            confirmed,
        )

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise PermissionError(
                "Automatic recovery disabled"
            )

        assessment, dispatch = (
            stage_service.prepare_mutation_dispatch(
                request=request,
                safety_service=safety_service,
                authorization=authorization,
                evidence=evidence,
            )
        )

        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        process_lock.assert_owned()

        return {
            "reason":
                "FOLLOWUP_DISPATCH_PREPARED_NO_SUBMISSION",
            "request": request,
            "assessment": assessment,
            "dispatch": dispatch,
            "evidence": evidence,
            "live_mutation_authorized": False,
            "promotion_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }


    def execute_cnpg_stage(
        self,
        *,
        request,
        stage_service,
        safety_service,
        authorization,
    ):
        """Connect CNPG execution to the Worker.

        Existing persistent fencing interlocks remain mandatory.
        """

        import os

        from app.models.cnpg_promotion import (
            CNPGPromotionRequest,
        )

        from app.services.cnpg_runtime_backend import (
            CNPGRuntimeBackend,
        )

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise PermissionError(
                "Automatic recovery disabled"
            )

        if os.environ.get(
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) != "true":
            raise PermissionError(
                "Automatic execution disabled"
            )

        if type(request) is not CNPGPromotionRequest:
            raise ValueError(
                "Invalid promotion request"
            )

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        if type(stage_service) is not (
            RecoveryStageExecutionService
        ):
            raise ValueError(
                "Invalid stage service"
            )

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()

        if (
            stage_service._connection is not connection
            or stage_service._process_lock is not process_lock
        ):
            raise PermissionError(
                "Stage context mismatch"
            )

        backend = CNPGRuntimeBackend(
            connection=connection,
            process_lock=process_lock,
        )

        # Check fencing before consuming dispatch eligibility.
        backend._assert_persistent_fencing_interlock(
            request=request,
        )

        try:
            prepared = self.prepare_followup_stage(
                request=request,
                stage_service=stage_service,
                safety_service=safety_service,
                authorization=authorization,
            )

            if prepared["reason"] != (
                "FOLLOWUP_DISPATCH_PREPARED_NO_SUBMISSION"
            ):
                raise RuntimeError(
                    "Unexpected preparation result"
                )

            if prepared["request"] != request:
                raise RuntimeError(
                    "Prepared request mismatch"
                )

            dispatch = prepared["dispatch"]

            stage_service.assert_dispatch_context(
                request=request,
                dispatch=dispatch,
            )

            process_lock.assert_owned()

            result = backend.submit(
                request=request,
                stage_service=stage_service,
                dispatch=dispatch,
            )

            if (
                result.get("operation_id")
                    != request.operation_id
                or result.get("journal_result_persisted")
                    is not True
                or result.get("promotion_verified")
                    is not False
                or result.get("next_stage_authorized")
                    is not False
                or result.get("retry_authorized")
                    is not False
                or result.get("lock_release_authorized")
                    is not False
            ):
                raise RuntimeError(
                    "Unexpected CNPG execution result"
                )

            process_lock.assert_owned()

            return {
                "reason":
                    "CNPG_INDEPENDENT_VERIFICATION_REQUIRED",
                "operation_id": request.operation_id,
                "journal_result_persisted": True,
                "promotion_verified": False,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

        except Exception:
            process_lock.assert_owned()

            row = connection.execute(
                """
                SELECT j.status
                FROM recovery_execution_operations o
                JOIN recovery_execution_journal j
                  ON j.operation_id = o.operation_id
                WHERE o.operation_id = ?
                  AND o.event_id = ?
                  AND o.incident_id = ?
                  AND o.stage = 'CNPG_PROMOTION'
                ORDER BY j.revision DESC
                LIMIT 1
                """,
                (
                    request.operation_id,
                    request.event_id,
                    request.incident_id,
                ),
            ).fetchone()

            if row is not None and row[0] in (
                "DISPATCHING",
                "RESULT_RECORDED",
                "RECONCILE_REQUIRED",
            ):
                stage_service.interrupt_stage(
                    request=request,
                    reason=(
                        "CNPG_WORKER_EXECUTION_REVIEW_REQUIRED"
                    ),
                )

            process_lock.assert_owned()
            raise



    def execute_postgres_stage(
        self,
        *,
        request,
        stage_service,
        safety_service,
        authorization,
    ):
        """Dispatch PostgreSQL write verification through the Worker."""

        from app.services.postgres_write_runtime import (
            PostgresWriteRuntime,
        )
        from app.services.postgres_write_transaction import (
            validate_probe_request,
        )
        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        request = validate_probe_request(request)

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()

        if type(stage_service) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage service")

        if (
            stage_service._connection is not connection
            or stage_service._process_lock is not process_lock
        ):
            raise PermissionError("Stage context mismatch")

        backend = PostgresWriteRuntime(
            connection=connection,
            process_lock=process_lock,
        )

        # Do not consume dispatch eligibility without fencing.
        backend._assert_live_interlock(request=request)

        try:
            prepared = self.prepare_followup_stage(
                request=request,
                stage_service=stage_service,
                safety_service=safety_service,
                authorization=authorization,
            )

            if (
                prepared["reason"]
                != "FOLLOWUP_DISPATCH_PREPARED_NO_SUBMISSION"
                or prepared["request"] != request
            ):
                raise RuntimeError("Invalid PostgreSQL dispatch")

            dispatch = prepared["dispatch"]

            stage_service.assert_dispatch_context(
                request=request,
                dispatch=dispatch,
            )

            backend._assert_live_interlock(request=request)
            process_lock.assert_owned()

            result = backend.submit_live(
                request=request,
                stage_service=stage_service,
                dispatch=dispatch,
            )

            if (
                result.get("operation_id") != request.operation_id
                or result.get("journal_result_persisted") is not True
                or result.get("independent_verification_required") is not True
                or result.get("write_verified") is not False
                or result.get("next_stage_authorized") is not False
                or result.get("retry_authorized") is not False
                or result.get("lock_release_authorized") is not False
            ):
                raise RuntimeError("Invalid PostgreSQL execution result")

            process_lock.assert_owned()

            return {
                "reason": "POSTGRES_INDEPENDENT_VERIFICATION_REQUIRED",
                "operation_id": request.operation_id,
                "journal_result_persisted": True,
                "write_verified": False,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

        except Exception:
            process_lock.assert_owned()

            row = connection.execute(
                """
                SELECT j.status
                FROM recovery_execution_operations o
                JOIN recovery_execution_journal j
                  ON j.operation_id = o.operation_id
                WHERE o.operation_id = ?
                  AND o.event_id = ?
                  AND o.incident_id = ?
                  AND o.stage = 'POSTGRES_WRITE'
                ORDER BY j.revision DESC
                LIMIT 1
                """,
                (
                    request.operation_id,
                    request.event_id,
                    request.incident_id,
                ),
            ).fetchone()

            if row is not None and row[0] in (
                "DISPATCHING",
                "RESULT_RECORDED",
                "RECONCILE_REQUIRED",
            ):
                stage_service.interrupt_stage(
                    request=request,
                    reason="POSTGRES_WORKER_EXECUTION_REVIEW_REQUIRED",
                )

            process_lock.assert_owned()
            raise

    def verify_postgres_stage(
        self,
        *,
        request,
        stage_service,
        verifier,
        expected_system_identifier,
    ):
        """Record independent PostgreSQL verification evidence."""

        from app.services.postgres_write_runtime import (
            PostgresWriteRuntime,
        )
        from app.services.postgres_write_transaction import (
            validate_probe_request,
        )
        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )
        from app.services.postgres_write_verifier import (
            PostgresWriteVerifier,
        )

        request = validate_probe_request(request)

        if type(stage_service) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage service")

        if type(verifier) is not PostgresWriteVerifier:
            raise TypeError("Invalid PostgreSQL verifier")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock is not self._process_lock
        ):
            raise PermissionError("Stage context mismatch")

        if (
            type(expected_system_identifier) is not str
            or not expected_system_identifier.isascii()
            or not expected_system_identifier.isdecimal()
            or int(expected_system_identifier) <= 0
        ):
            raise ValueError("Invalid PostgreSQL system identifier")

        self._process_lock.assert_owned()

        backend = PostgresWriteRuntime(
            connection=self._connection,
            process_lock=self._process_lock,
        )

        backend._assert_live_interlock(request=request)

        entry = backend.verify_submission(
            request=request,
            stage_service=stage_service,
            verifier=verifier,
            expected_system_identifier=expected_system_identifier,
        )

        if (
            entry.operation.operation_id != request.operation_id
            or entry.status.value != "VERIFIED"
            or entry.revision != 3
        ):
            raise RuntimeError("Invalid PostgreSQL verification result")

        self._process_lock.assert_owned()

        return {
            "reason": "POSTGRES_VERIFICATION_RECORDED",
            "operation_id": request.operation_id,
            "journal_verified": True,
            "write_verified": True,
            "next_stage_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }


    def execute_cloudflare_stage(
        self,
        *,
        request,
        stage_service,
        safety_service,
        authorization,
    ):
        from app.models.cloudflare_dns import (
            CloudflareDNSRequest,
            CloudflareDNSExecutionResult,
            CloudflareDNSExecutionStatus,
        )
        from app.services.cloudflare_runtime_backend import (
            CloudflareRuntimeBackend,
        )

        if type(request) is not CloudflareDNSRequest:
            raise TypeError("Invalid DNS request")

        request = CloudflareDNSRequest.model_validate(
            request.model_dump()
        )

        connection = self._connection
        process_lock = self._process_lock

        process_lock.assert_owned()

        backend = CloudflareRuntimeBackend(
            connection=connection,
            process_lock=process_lock,
            stage_service=stage_service,
        )

        backend._assert_persistent_fencing_interlock(
            request=request,
        )

        try:
            prepared = self.prepare_followup_stage(
                request=request,
                stage_service=stage_service,
                safety_service=safety_service,
                authorization=authorization,
            )

            if (
                prepared["reason"]
                    != "FOLLOWUP_DISPATCH_PREPARED_NO_SUBMISSION"
                or prepared["request"] != request
            ):
                raise RuntimeError("Invalid DNS dispatch")

            dispatch = prepared["dispatch"]

            stage_service.assert_dispatch_context(
                request=request,
                dispatch=dispatch,
            )

            backend._assert_mutation_interlock(
                request=request,
                dispatch=dispatch,
            )

            process_lock.assert_owned()

            result = backend.submit(
                request=request,
                dispatch=dispatch,
            )

            entry = result["journal_entry"]
            execution = result["execution"]

            if (
                result["operation_id"] != request.operation_id
                or entry.operation_id != request.operation_id
                or entry.status.value != "RESULT_RECORDED"
                or entry.revision != 2
                or type(execution) is not CloudflareDNSExecutionResult
                or execution.request != request
                or execution.status is not CloudflareDNSExecutionStatus.UPDATED
                or execution.executor != "live:cloudflare-dns"
                or result["independent_verification_required"] is not True
                or result["retry_allowed"] is not False
                or result["next_stage_authorized"] is not False
                or result["lock_release_allowed"] is not False
            ):
                raise RuntimeError("Invalid DNS execution result")

            process_lock.assert_owned()

            return {
                "reason": "CLOUDFLARE_INDEPENDENT_VERIFICATION_REQUIRED",
                "operation_id": request.operation_id,
                "execution": execution,
                "journal_result_persisted": True,
                "dns_verified": False,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

        except Exception:
            process_lock.assert_owned()

            row = connection.execute(
                """
                SELECT j.status
                FROM recovery_execution_operations o
                JOIN recovery_execution_journal j
                  ON j.operation_id = o.operation_id
                WHERE o.operation_id = ?
                  AND o.event_id = ?
                  AND o.incident_id = ?
                  AND o.stage = 'CLOUDFLARE_DNS'
                ORDER BY j.revision DESC
                LIMIT 1
                """,
                (
                    request.operation_id,
                    request.event_id,
                    request.incident_id,
                ),
            ).fetchone()

            if row is not None and row[0] in (
                "DISPATCHING",
                "RESULT_RECORDED",
            ):
                stage_service.interrupt_stage(
                    request=request,
                    reason="CLOUDFLARE_WORKER_EXECUTION_REVIEW_REQUIRED",
                )

            process_lock.assert_owned()
            raise

    def verify_cloudflare_stage(
        self,
        *,
        request,
        stage_service,
        execution,
        verifier,
    ):
        from app.models.cloudflare_dns import (
            CloudflareDNSRequest,
            CloudflareDNSExecutionResult,
        )
        from app.services.cloudflare_dns_verifier import (
            CloudflareDNSVerifier,
        )
        from app.services.cloudflare_runtime_backend import (
            CloudflareRuntimeBackend,
        )

        if type(request) is not CloudflareDNSRequest:
            raise TypeError("Invalid DNS request")

        request = CloudflareDNSRequest.model_validate(
            request.model_dump()
        )

        if type(execution) is not CloudflareDNSExecutionResult:
            raise TypeError("Invalid DNS execution")

        if execution.request != request:
            raise PermissionError("DNS execution mismatch")

        if type(verifier) is not CloudflareDNSVerifier:
            raise TypeError("Invalid DNS verifier")

        self._process_lock.assert_owned()

        backend = CloudflareRuntimeBackend(
            connection=self._connection,
            process_lock=self._process_lock,
            stage_service=stage_service,
        )

        backend._assert_persistent_fencing_interlock(
            request=request,
        )

        entry = backend.verify_submission(
            request=request,
            execution=execution,
            verifier=verifier,
        )

        if (
            entry.operation.operation_id != request.operation_id
            or entry.status.value != "VERIFIED"
            or entry.revision != 3
        ):
            raise RuntimeError("Invalid DNS verification result")

        self._process_lock.assert_owned()

        return {
            "reason": "CLOUDFLARE_VERIFICATION_RECORDED",
            "operation_id": request.operation_id,
            "journal_verified": True,
            "dns_verified": True,
            "service_verified": False,
            "next_stage_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }



    def observe_external_service_live(self):
        """Read-only public service observation.

        Observation is not recovery completion evidence.
        """
        from app.services.external_service_deadline import (
            DeadlineServiceObserver,
        )

        self._process_lock.assert_owned()

        result = DeadlineServiceObserver().observe(
            target="PUBLIC",
        )

        self._process_lock.assert_owned()

        return {
            "observation": result.observation,
            "observation_completed": result.completed,
            "reason": result.reason,
            "journal_verified": False,
            "service_verified": False,
            "finalization_authorized": False,
            "next_stage_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }



    def _record_authorized_external_probe(
        self, *, request, authorization, probe
    ):
        from app.core.external_service_probe_authorization import (
            ExternalServiceProbeAuthorization,
        )
        from app.services.external_service_probe import (
            ExternalServiceProbe,
        )

        self._process_lock.assert_owned()

        self._assert_external_service_live_interlock(
            request=request,
        )

        if type(authorization) is not ExternalServiceProbeAuthorization:
            raise ValueError("Invalid external probe authorization")

        if type(probe) is not ExternalServiceProbe:
            raise ValueError("Invalid external probe executor")

        if authorization._request != request:
            raise ValueError("External probe request mismatch")

        try:
            eligibility = authorization.issue()

            def interlock():
                self._process_lock.assert_owned()
                self._assert_external_service_live_interlock(
                    request=request,
                )

            entry = probe.execute_authorized(
                request=request,
                authorization=authorization,
                eligibility=eligibility,
                interlock=interlock,
            )

            self._process_lock.assert_owned()

            return {
                "entry": entry,
                "probe_recorded": True,
                "probe_successful": entry.probe.successful,
                "journal_verified": False,
                "finalization_authorized": False,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

        except BaseException:
            authorization.close()
            raise



    def _run_external_service_probe_session(
        self, *, request, authorization, probe
    ):
        from app.core.external_service_probe_authorization import (
            ExternalServiceProbeAuthorization,
            MAX_PROBES,
        )
        from app.services.external_service_probe import (
            ExternalServiceProbe,
        )

        self._process_lock.assert_owned()
        self._assert_external_service_live_interlock(
            request=request,
        )

        if type(authorization) is not ExternalServiceProbeAuthorization:
            raise ValueError("Invalid external authorization")

        if type(probe) is not ExternalServiceProbe:
            raise ValueError("Invalid external probe")

        if authorization._request != request:
            raise ValueError("External request mismatch")

        required = request.required_consecutive_successes

        if type(required) is not int or not 1 <= required <= MAX_PROBES:
            raise ValueError("Invalid consecutive success requirement")

        consecutive = 0

        try:
            authorization.start()

            for _ in range(MAX_PROBES):
                self._process_lock.assert_owned()
                self._assert_external_service_live_interlock(
                    request=request,
                )

                recorded = self._record_authorized_external_probe(
                    request=request,
                    authorization=authorization,
                    probe=probe,
                )

                if recorded["probe_recorded"] is not True:
                    raise RuntimeError("Probe record missing")

                successful = recorded["probe_successful"]

                if type(successful) is not bool:
                    raise RuntimeError("Invalid probe outcome")

                consecutive = (
                    consecutive + 1 if successful else 0
                )

                if not successful:
                    raise PermissionError(
                        "External service probe unsuccessful"
                    )

                if consecutive < required:
                    from datetime import (
                        datetime,
                        timedelta,
                        timezone,
                    )
                    from time import sleep

                    previous = recorded["entry"]

                    earliest = max(
                        previous.recorded_at,
                        previous.probe.checked_at
                        + timedelta(
                            seconds=(
                                request.minimum_probe_interval_seconds
                            )
                        ),
                    )

                    deadline = (
                        request.requested_at
                        + timedelta(
                            seconds=request.verification_window_seconds
                        )
                    )

                    if earliest >= deadline:
                        raise PermissionError(
                            "External probe window exhausted"
                        )

                    delay = (
                        earliest - datetime.now(timezone.utc)
                    ).total_seconds()

                    if delay > 0:
                        sleep(delay)

                    self._process_lock.assert_owned()

                    self._assert_external_service_live_interlock(
                        request=request,
                    )

                    continue

                self._process_lock.assert_owned()
                self._assert_external_service_live_interlock(
                    request=request,
                )

                entry = authorization.record_aggregate_verification(
                    evidence_reference=(
                        "live:external-service:"
                        + str(request.operation_id)
                    ),
                )

                self._process_lock.assert_owned()

                return {
                    "entry": entry,
                    "journal_verified": True,
                    "finalization_authorized": False,
                    "next_stage_authorized": False,
                    "retry_authorized": False,
                    "lock_release_authorized": False,
                }

            raise RuntimeError(
                "EXTERNAL_SERVICE_CONSECUTIVE_SUCCESS_NOT_REACHED"
            )

        finally:
            authorization.close()



    def execute_external_service_verified_session(
        self, *, request, authorization, probe=None
    ):
        self._process_lock.assert_owned()

        self._assert_external_service_live_interlock(
            request=request,
        )

        if probe is None:
            raise PermissionError(
                "EXTERNAL_SERVICE_EXECUTION_CONTROLS_REQUIRED"
            )

        result = self._run_external_service_probe_session(
            request=request,
            authorization=authorization,
            probe=probe,
        )

        self._process_lock.assert_owned()

        if result["journal_verified"] is not True:
            raise RuntimeError(
                "EXTERNAL_SERVICE_JOURNAL_NOT_VERIFIED"
            )

        for key in (
            "finalization_authorized",
            "next_stage_authorized",
            "retry_authorized",
            "lock_release_authorized",
        ):
            if result[key] is not False:
                raise PermissionError(
                    "EXTERNAL_SERVICE_UNEXPECTED_AUTHORITY"
                )

        return result

    def execute_external_service_stage(
        self,
        *,
        request,
        authorization,
    ):
        """Connect the external service preparation boundary.

        No probe dispatch or finalization authority is granted.
        """
        from app.services.external_service_authorized_observation import (
            ExternalServiceAuthorizedObservation,
        )

        self._process_lock.assert_owned()

        self._assert_external_service_live_interlock(
            request=request,
        )


        observation = ExternalServiceAuthorizedObservation(
            authorization=authorization,
            request=request,
        )

        decision = observation.execute()

        self._process_lock.assert_owned()

        if (
            decision.dispatch_authorized is not False
            or decision.journal_recording_authorized is not False
            or decision.finalization_authorized is not False
            or decision.lock_release_allowed is not False
        ):
            raise PermissionError(
                "EXTERNAL_SERVICE_EXECUTION_NOT_AUTHORIZED"
            )

        raise PermissionError(
            "EXTERNAL_SERVICE_EXECUTION_CONTROLS_REQUIRED"
        )


    def _assert_external_service_live_interlock(
        self, *, request
    ):
        self._process_lock.assert_owned()

        from app.services.persistent_fencing_interlock import (
            require_persistent_fencing,
        )
        require_persistent_fencing(
            reason='EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED',
            request=request,
            runtime=self,
        )















