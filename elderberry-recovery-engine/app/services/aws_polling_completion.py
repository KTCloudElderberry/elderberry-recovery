"""Persist polling outcomes and guarded HOLD transitions.

No AWS mutation, promotion, or lock release is performed.
"""

from dataclasses import dataclass
from datetime import datetime
import sqlite3

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)
from app.db.aws_polling_repository import (
    AWSPollingRepository,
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
from app.services.recovery_execution_journal import (
    RecoveryExecutionJournalService,
)
from app.services.aws_fencing_journal import (
    assess_aws_journal,
)
from app.services.aws_fencing_polling import (
    AWSFencingPollingDecision,
)
from app.models.primary_fencing import FencingRequest
from app.models.recovery import RecoveryStatus
from app.models.recovery_execution_journal import (
    JournalStatus,
    STAGE_ORDER,
)


@dataclass(frozen=True)
class PollingCompletion:

    reason: str
    outcome_persisted: bool = False
    reconcile_recorded: bool = False
    hold_recorded: bool = False
    verification_candidate: bool = False

    @property
    def promotion_authorized(self):
        return False

    @property
    def retry_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


class PollingCompletionError(RuntimeError):
    pass


def complete_polling(
    *,
    connection,
    process_lock,
    operation_id,
    decision,
):
    """Persist an outcome and reconcile interrupted recovery.

    Each durable boundary is checked before continuation.
    Reinvocation with the same outcome supports repair after
    interruption between separate repository transactions.
    """

    if type(connection) is not sqlite3.Connection:
        raise PollingCompletionError(
            "Invalid connection"
        )

    if type(process_lock) is not RecoveryProcessLock:
        raise PollingCompletionError(
            "Invalid process lock"
        )

    if type(decision) is not AWSFencingPollingDecision:
        raise PollingCompletionError(
            "Invalid decision"
        )

    if connection.in_transaction:
        raise PollingCompletionError(
            "Existing transaction"
        )

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PollingCompletionError(
            "Foreign keys disabled"
        )

    process_lock.assert_owned()

    aws = AWSFencingRecordRepository(connection)

    outcomes = AWSPollingRepository(connection)

    journal_repo = RecoveryExecutionJournalRepository(
        connection=connection
    )

    journal = RecoveryExecutionJournalService(
        repository=journal_repo
    )

    states = RecoveryOrchestrationRepository(
        connection=connection,
        process_lock=process_lock,
    )

    record = aws.load(
        operation_id=operation_id
    )

    latest = journal_repo.get_latest(operation_id)

    if latest is None:
        raise PollingCompletionError(
            "Missing journal operation"
        )

    operation = latest.operation

    if (
        operation.operation_id != operation_id
        or operation.stage != STAGE_ORDER[0]
        or record["update_id"] != decision.update_id
    ):
        raise PollingCompletionError(
            "Operation identity mismatch"
        )

    request = FencingRequest.model_validate(
        record["request"]
    )

    if (
        request.operation_id != operation_id
        or request.event_id != operation.event_id
        or request.incident_id != operation.incident_id
    ):
        raise PollingCompletionError(
            "Request identity mismatch"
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
            or row[0] != operation.incident_id
            or row[1] != "OPEN"
            or row[2] != "SITE_OUTAGE"
            or datetime.fromisoformat(row[4])
                != operation.lock_acquired_at
        ):
            raise PollingCompletionError(
                "Active recovery context changed"
            )

        return RecoveryStatus(row[3])

    current = active_status()

    stored = outcomes.load(
        operation_id=operation_id
    )

    if stored is not None and stored != decision:
        raise PollingCompletionError(
            "Conflicting durable outcome"
        )

    if latest.status is JournalStatus.RESULT_RECORDED:

        if current is not RecoveryStatus.VALIDATING:
            raise PollingCompletionError(
                "Unexpected fencing state"
            )

        candidate = assess_aws_journal(
            record=record,
            journal=latest,
        )

        if not candidate.polling_candidate:
            raise PollingCompletionError(
                "Invalid polling journal context"
            )

    elif latest.status is JournalStatus.RECONCILE_REQUIRED:

        if (
            stored != decision
            or not decision.reconcile_required
            or current not in (
                RecoveryStatus.VALIDATING,
                RecoveryStatus.HOLD,
            )
        ):
            raise PollingCompletionError(
                "Invalid reconciliation repair context"
            )

    else:
        raise PollingCompletionError(
            "Unsupported journal state"
        )

    connection.execute("BEGIN IMMEDIATE")

    try:
        process_lock.assert_owned()

        if active_status() != current:
            raise PollingCompletionError(
                "Recovery state changed"
            )

        outcomes.save(
            operation_id=operation_id,
            decision=decision,
        )

        process_lock.assert_owned()
        connection.commit()

    except BaseException:
        connection.rollback()
        raise

    if decision.verification_candidate:

        return PollingCompletion(
            reason="INDEPENDENT_FENCING_VERIFICATION_REQUIRED",
            outcome_persisted=True,
            verification_candidate=True,
        )

    if latest.status is JournalStatus.RESULT_RECORDED:

        process_lock.assert_owned()

        journal.record_reconcile_required(
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
            reason=decision.reason,
        )

    latest = journal_repo.get_latest(operation_id)

    if latest.status is not JournalStatus.RECONCILE_REQUIRED:
        raise PollingCompletionError(
            "Reconciliation persistence failed"
        )

    current = active_status()

    if current is RecoveryStatus.VALIDATING:

        states.transition_owned(
            event_id=operation.event_id,
            incident_id=operation.incident_id,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
            expected_status=RecoveryStatus.VALIDATING,
            new_status=RecoveryStatus.HOLD,
            reason=decision.reason,
        )

    if active_status() is not RecoveryStatus.HOLD:
        raise PollingCompletionError(
            "HOLD persistence failed"
        )

    process_lock.assert_owned()

    return PollingCompletion(
        reason=decision.reason,
        outcome_persisted=True,
        reconcile_recorded=True,
        hold_recorded=True,
    )
