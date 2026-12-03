from datetime import datetime, timedelta, timezone
import os

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.models.primary_fencing import FencingRequest

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.recovery_execution_journal import (
    restore_journal_request,
)

from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)


MAX_DISPATCH_TRUST_AGE = timedelta(seconds=30)


class FencingDispatchTrustError(PermissionError):
    pass


class FencingDispatchTrustValidator:

    def __init__(self, *, connection, process_lock):
        self._connection = connection
        self._process_lock = process_lock

        self._trust = PostgresTrustRepository(
            connection=connection,
            process_lock=process_lock,
        )

        self._journal = (
            RecoveryExecutionJournalRepository(
                connection=connection,
            )
        )

    def _guard(self):
        self._trust._guard()

        self._process_lock.assert_owned()

        if any(
            os.environ.get(name) != "true"
            for name in (
                "ELDERBERRY_AUTO_RECOVERY_ENABLED",
                "ELDERBERRY_AUTO_EXECUTION_ENABLED",
            )
        ):
            raise FencingDispatchTrustError(
                "Automatic execution policy blocked"
            )

    def _assert_fresh(self, evidence, operation):
        now = datetime.now(timezone.utc)

        if not (
            operation.lock_acquired_at
            <= evidence.observed_at
            <= evidence.recorded_at
            <= operation.requested_at
            <= now
        ):
            raise FencingDispatchTrustError(
                "Invalid fencing trust chronology"
            )

        for timestamp in (
            evidence.observed_at,
            evidence.recorded_at,
            operation.requested_at,
        ):
            if not (
                timedelta(0)
                <= now - timestamp
                <= MAX_DISPATCH_TRUST_AGE
            ):
                raise FencingDispatchTrustError(
                    "Fencing trust evidence expired"
                )

    def validate(
        self,
        *,
        request,
        stage_service,
        expected_status,
    ):
        self._guard()

        if type(request) is not FencingRequest:
            raise TypeError("Invalid fencing request")

        if type(stage_service) is not (
            RecoveryStageExecutionService
        ):
            raise TypeError("Invalid stage service")

        if (
            stage_service._connection
                is not self._connection
            or stage_service._process_lock
                is not self._process_lock
        ):
            raise FencingDispatchTrustError(
                "Stage execution context mismatch"
            )

        if expected_status is JournalStatus.INTENT_RECORDED:
            revision = 0
        elif expected_status is JournalStatus.DISPATCHING:
            revision = 1
        else:
            raise FencingDispatchTrustError(
                "Unsupported fencing trust stage"
            )

        operation = stage_service._operation(request)

        history = self._journal.get_history(
            request.operation_id
        )

        if (
            len(history) != revision + 1
            or history[-1].status is not expected_status
            or history[-1].revision != revision
            or history[-1].operation != operation
        ):
            raise FencingDispatchTrustError(
                "Unexpected fencing journal state"
            )

        active_history = stage_service._history(
            operation,
            include_current=True,
        )

        if (
            not active_history
            or active_history[-1] != history[-1]
        ):
            raise FencingDispatchTrustError(
                "Active fencing history mismatch"
            )

        stage_service._assert_active(
            operation,
            active_history,
        )

        locked = self._journal.list_locked_operations()

        if locked != (history[-1],):
            raise FencingDispatchTrustError(
                "Unexpected locked execution"
            )

        stored, payload = (
            self._journal.load_durable_request(
                operation_id=request.operation_id,
            )
        )

        if stored != operation:
            raise FencingDispatchTrustError(
                "Durable operation mismatch"
            )

        if restore_journal_request(
            operation=stored,
            request_json=payload,
        ) != request:
            raise FencingDispatchTrustError(
                "Durable fencing request mismatch"
            )

        evidence = self._trust.load(
            fencing_operation_id=request.operation_id,
        )

        for name in (
            "event_id",
            "incident_id",
            "attempt_id",
            "lock_acquired_at",
        ):
            if getattr(evidence, name) != getattr(
                operation, name
            ):
                raise FencingDispatchTrustError(
                    "Fencing trust identity mismatch"
                )

        if (
            evidence.fencing_operation_id
            != operation.operation_id
        ):
            raise FencingDispatchTrustError(
                "Fencing operation identity mismatch"
            )

        self._assert_fresh(evidence, operation)

        resolved = self._connection.execute(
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

        if resolved is not None:
            raise FencingDispatchTrustError(
                "Diagnosis already resolved"
            )

        if self._trust.load(
            fencing_operation_id=request.operation_id,
        ) != evidence:
            raise FencingDispatchTrustError(
                "Fencing trust evidence changed"
            )

        if self._journal.get_history(
            request.operation_id
        ) != history:
            raise FencingDispatchTrustError(
                "Fencing journal changed"
            )

        if self._journal.list_locked_operations() != locked:
            raise FencingDispatchTrustError(
                "Locked execution changed"
            )

        active_history = stage_service._history(
            operation,
            include_current=True,
        )

        if (
            not active_history
            or active_history[-1] != history[-1]
        ):
            raise FencingDispatchTrustError(
                "Active fencing history mismatch"
            )

        stage_service._assert_active(
            operation,
            active_history,
        )

        self._guard()
        self._assert_fresh(evidence, operation)

        return evidence
