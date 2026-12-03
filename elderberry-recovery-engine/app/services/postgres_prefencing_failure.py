"""Isolated pre-fencing failure handling.

No infrastructure mutation or retry authority.
"""

from datetime import datetime

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)
from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)
from app.db.recovery_orchestration_repository import (
    RecoveryOrchestrationRepository,
)
from app.models.primary_fencing import FencingRequest
from app.models.recovery import RecoveryStatus
from app.models.recovery_execution_journal import (
    JournalStatus,
    STAGE_ORDER,
)
from app.services.recovery_execution_journal import (
    build_journal_operation,
    restore_journal_request,
)
from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)


class PreFencingFailureError(PermissionError):
    pass


class PreFencingFailureHandler:

    def __init__(self, *, connection, process_lock):
        self._connection = connection
        self._lock = process_lock

        self._trust = PostgresTrustRepository(
            connection=connection,
            process_lock=process_lock,
        )

        self._journal = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        self._states = RecoveryOrchestrationRepository(
            connection=connection,
            process_lock=process_lock,
        )

    def _guard(self):
        self._trust._guard()
        self._lock.assert_owned()

    def _context(self, *, request, lock_acquired_at):
        self._guard()

        rows = self._connection.execute("""
            SELECT e.incident_id,
                   e.incident_status,
                   e.failure_type,
                   e.status,
                   l.acquired_at,
                   e.reason
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND l.lock_name = 'GLOBAL_RECOVERY'
        """, (request.event_id,)).fetchall()

        if len(rows) != 1:
            raise PreFencingFailureError(
                "Recovery ownership unavailable"
            )

        row = rows[0]

        if (
            tuple(row[:3]) != (
                request.incident_id,
                "OPEN",
                "SITE_OUTAGE",
            )
            or datetime.fromisoformat(row[4])
                != lock_acquired_at
        ):
            raise PreFencingFailureError(
                "Recovery ownership changed"
            )

        return row[3], row[5]

    def hold(
        self,
        *,
        request,
        attempt_id,
        lock_acquired_at,
        reason,
    ):
        self._guard()

        if type(request) is not FencingRequest:
            raise TypeError("Fencing request required")

        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
        )

        if operation.stage is not STAGE_ORDER[0]:
            raise PreFencingFailureError(
                "Unexpected recovery stage"
            )

        if (
            type(reason) is not str
            or not 1 <= len(reason) <= 1024
            or reason.strip() != reason
            or any(
                ord(char) < 32 or ord(char) == 127
                for char in reason
            )
        ):
            raise ValueError("Invalid failure reason")

        arguments = {
            "request": request,
            "lock_acquired_at": lock_acquired_at,
        }

        status, _ = self._context(**arguments)

        if status != "VALIDATING":
            raise PreFencingFailureError(
                "Active validation required"
            )

        history = self._journal.list_locked_operations()

        if history:
            if (
                len(history) != 1
                or history[0].operation != operation
            ):
                raise PreFencingFailureError(
                    "Conflicting durable execution"
                )

            latest = history[0]

            if latest.status not in (
                JournalStatus.INTENT_RECORDED,
                JournalStatus.HOLD,
            ):
                raise PreFencingFailureError(
                    "Unexpected execution state"
                )

            stored, payload = (
                self._journal.load_durable_request(
                    operation_id=operation.operation_id,
                )
            )

            if (
                stored != operation
                or restore_journal_request(
                    operation=stored,
                    request_json=payload,
                ) != request
            ):
                raise PreFencingFailureError(
                    "Durable request mismatch"
                )

            stage = RecoveryStageExecutionService(
                connection=self._connection,
                process_lock=self._lock,
                attempt_id=attempt_id,
                lock_acquired_at=lock_acquired_at,
            )

            state = stage.interrupt_stage(
                request=request,
                reason=reason,
            )

            confirmed = self._journal.get_latest(
                operation.operation_id
            )

            if (
                confirmed is None
                or confirmed.operation != operation
                or confirmed.status is not JournalStatus.HOLD
            ):
                raise PreFencingFailureError(
                    "Journal HOLD not confirmed"
                )

        else:
            state = self._states.transition_owned(
                event_id=request.event_id,
                incident_id=request.incident_id,
                attempt_id=attempt_id,
                lock_acquired_at=lock_acquired_at,
                expected_status=RecoveryStatus.VALIDATING,
                new_status=RecoveryStatus.HOLD,
                reason=reason,
            )

            if self._journal.list_locked_operations():
                raise PreFencingFailureError(
                    "Unexpected journal creation"
                )

        self._guard()

        if (
            state.status is not RecoveryStatus.HOLD
            or self._context(**arguments)
                != ("HOLD", reason)
        ):
            raise PreFencingFailureError(
                "Durable HOLD not confirmed"
            )

        return {
            "reason": reason,
            "state_transition": state,
            "dispatch_authorized": False,
            "promotion_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }
