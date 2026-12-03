"""Read-only AWS durable submission evidence validation.

Successful validation is not persistent fencing evidence.
No promotion or recovery execution authority is granted.
"""

from dataclasses import dataclass
from uuid import UUID

from datetime import datetime

from app.services.aws_durable_fencing_timing import (
    validate_durable_fencing_timing,
)

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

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

from app.models.primary_fencing import (
    FencingRequest,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
)

from app.services.aws_fencing_journal import (
    assess_aws_journal,
)

from app.services.aws_fencing_journal_freshness import (
    assess_journal_fencing_freshness,
)


@dataclass(frozen=True)
class AWSDurableEvidenceDecision:

    valid: bool
    reason: str
    update_id: str | None = None

    @property
    def promotion_authorized(self):
        return False

    @property
    def retry_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False

    @property
    def persistent_fence_confirmed(self):
        return False

    @property
    def write_block_confirmed(self):
        return False


def assess_durable_fencing_evidence(
    *,
    connection,
    process_lock,
    operation_id,
    observation_checked_at,
    context_guard,
):
    import sqlite3

    def reject(reason):
        return AWSDurableEvidenceDecision(
            valid=False,
            reason=reason,
        )

    if type(connection) is not sqlite3.Connection:
        raise ValueError("Invalid database connection")

    if type(process_lock) is not RecoveryProcessLock:
        raise ValueError("Invalid process lock")

    if not callable(context_guard):
        raise ValueError("Missing recovery context guard")

    if (
        type(operation_id) is not str
        or str(UUID(operation_id)) != operation_id
        or UUID(operation_id).int == 0
    ):
        raise ValueError("Invalid operation identity")

    def guard():
        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Unexpected transaction")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

        if context_guard() is not True:
            raise RuntimeError("Recovery context changed")

        process_lock.assert_owned()

    guard()

    aws = AWSFencingRecordRepository(connection)

    polling = AWSPollingRepository(connection)

    submission = AWSSubmissionGuard(
        connection=connection,
        process_lock=process_lock,
    )

    journal = RecoveryExecutionJournalRepository(
        connection=connection,
    )

    def snapshot():
        guard()

        record = aws.load(
            operation_id=operation_id
        )

        outcome = polling.load(
            operation_id=operation_id
        )

        receipt_guard = submission.load(
            operation_id=operation_id
        )

        latest = journal.get_latest(
            operation_id
        )

        history = tuple(
            journal.get_history(operation_id)
        )

        submission_times = connection.execute(
            '''
            SELECT created_at, updated_at
            FROM main.aws_submission_guards
            WHERE operation_id = ?
            ''',
            (operation_id,),
        ).fetchone()

        polling_time = connection.execute(
            '''
            SELECT recorded_at
            FROM main.aws_fencing_polling_outcomes
            WHERE operation_id = ?
            ''',
            (operation_id,),
        ).fetchone()

        guard()

        return (
            record,
            outcome,
            receipt_guard,
            latest,
            history,
            tuple(submission_times)
                if submission_times is not None else None,
            tuple(polling_time)
                if polling_time is not None else None,
        )

    try:
        baseline = snapshot()

        (
            record,
            outcome,
            receipt_guard,
            latest,
            history,
            submission_times,
            polling_time,
        ) = baseline

        if (
            record is None
            or outcome is None
            or receipt_guard is None
            or latest is None
        ):
            return reject("DURABLE_EVIDENCE_MISSING")

        if (
            len(history) != 3
            or history[-1] != latest
            or latest.revision != 2
            or latest.status.value != "RESULT_RECORDED"
            or latest.operation.stage.value
                != "PRIMARY_FENCING"
        ):
            return reject("INVALID_JOURNAL_STATE")

        operation = latest.operation

        request = FencingRequest.model_validate(
            record["request"]
        )

        if (
            operation.operation_id != operation_id
            or request.operation_id != operation_id
            or build_journal_operation(
                request=request,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
            ) != operation
        ):
            return reject("DURABLE_REQUEST_MISMATCH")

        if record["state"] != "RECEIPT_RECORDED":
            return reject("AWS_RECEIPT_NOT_RECORDED")

        update_id = record["update_id"]

        if (
            type(update_id) is not str
            or str(UUID(update_id)) != update_id
            or UUID(update_id).int == 0
        ):
            return reject("INVALID_AWS_UPDATE_ID")

        if (
            receipt_guard["state"]
                != "RECEIPT_CONFIRMED"
            or receipt_guard["update_id"] != update_id
            or receipt_guard["retry_authorized"]
                is not False
            or receipt_guard["live_mutation_authorized"]
                is not False
        ):
            return reject("INVALID_SUBMISSION_GUARD")

        if (
            outcome.update_id != update_id
            or outcome.update_status != "Successful"
            or outcome.verification_candidate is not True
            or outcome.reconcile_required is not False
            or outcome.persistent_fence_confirmed
                is not False
            or outcome.promotion_authorized is not False
            or outcome.retry_authorized is not False
            or outcome.lock_release_authorized is not False
        ):
            return reject("INVALID_POLLING_EVIDENCE")

        journal_decision = assess_aws_journal(
            record=record,
            journal=latest,
        )

        if journal_decision.polling_candidate is not True:
            return reject("AWS_JOURNAL_MISMATCH")

        if (
            submission_times is None
            or polling_time is None
        ):
            return reject("DURABLE_TIMESTAMPS_MISSING")

        def parse_timestamp(value):
            if type(value) is not str:
                raise ValueError("Invalid durable timestamp")

            return datetime.fromisoformat(
                value.replace("Z", "+00:00")
            )

        def timing_valid():
            return validate_durable_fencing_timing(
                lock_acquired_at=operation.lock_acquired_at,
                requested_at=operation.requested_at,
                dispatched_at=history[1].recorded_at,
                submission_started_at=parse_timestamp(
                    submission_times[0]
                ),
                execution_completed_at=(
                    latest.execution_completed_at
                ),
                receipt_recorded_at=parse_timestamp(
                    record["updated_at"]
                ),
                receipt_confirmed_at=parse_timestamp(
                    submission_times[1]
                ),
                journal_recorded_at=latest.recorded_at,
                polling_recorded_at=parse_timestamp(
                    polling_time[0]
                ),
                observation_checked_at=observation_checked_at,
            )

        if timing_valid() is not True:
            return reject("INVALID_DURABLE_CHRONOLOGY")

        def bound_context():
            return snapshot() == baseline

        freshness = assess_journal_fencing_freshness(
            journal_repository=journal,
            process_lock=process_lock,
            operation_id=operation_id,
            observation_checked_at=observation_checked_at,
            context_guard=bound_context,
        )

        if freshness.valid is not True:
            return reject(freshness.reason)

        if bound_context() is not True:
            return reject("DURABLE_EVIDENCE_CHANGED")

        guard()

        if timing_valid() is not True:
            return reject("DURABLE_CHRONOLOGY_EXPIRED")

        return AWSDurableEvidenceDecision(
            valid=True,
            reason="AWS_DURABLE_EVIDENCE_VALID",
            update_id=update_id,
        )

    except Exception:
        guard()
        return reject("DURABLE_EVIDENCE_UNAVAILABLE")
