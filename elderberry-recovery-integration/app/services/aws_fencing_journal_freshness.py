"""Validate AWS asynchronous chronology against journal history.

A successful decision is not persistent fencing evidence
and grants no recovery execution authority.
"""

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.services.aws_fencing_freshness import (
    AWSFencingFreshnessDecision,
    assess_aws_fencing_freshness,
)


def assess_journal_fencing_freshness(
    *,
    journal_repository,
    process_lock,
    operation_id,
    observation_checked_at,
    context_guard,
):
    def reject(reason):
        return AWSFencingFreshnessDecision(
            valid=False,
            reason=reason,
        )

    if type(journal_repository) is not (
        RecoveryExecutionJournalRepository
    ):
        raise ValueError("Invalid journal repository")

    if type(process_lock) is not RecoveryProcessLock:
        raise ValueError("Invalid process lock")

    if not callable(context_guard):
        raise ValueError("Missing recovery context guard")

    connection = journal_repository._connection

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

    def snapshot():
        guard()

        latest = journal_repository.get_latest(
            operation_id
        )

        if latest is None:
            raise RuntimeError("Missing fencing journal")

        operation = latest.operation

        if operation.operation_id != operation_id:
            raise RuntimeError("Operation identity mismatch")

        if operation.stage.value != "PRIMARY_FENCING":
            raise RuntimeError("Unexpected recovery stage")

        if (
            latest.status.value != "RESULT_RECORDED"
            or latest.revision != 2
            or latest.executor != "aws:eks-fencing"
            or latest.outcome.value != "REQUESTED"
        ):
            raise RuntimeError("Unexpected journal result")

        entries = tuple(
            journal_repository.get_history(operation_id)
        )

        if tuple(
            entry.revision for entry in entries
        ) != (0, 1, 2):
            raise RuntimeError("Unexpected journal revisions")

        if tuple(
            entry.status.value for entry in entries
        ) != (
            "INTENT_RECORDED",
            "DISPATCHING",
            "RESULT_RECORDED",
        ):
            raise RuntimeError("Unexpected journal history")

        if any(
            entry.operation != operation
            or entry.revision != index
            for index, entry in enumerate(entries)
        ):
            raise RuntimeError("Journal identity mismatch")

        if entries[-1] != latest:
            raise RuntimeError("Latest journal mismatch")

        if not (
            operation.requested_at
            <= entries[0].recorded_at
            <= entries[1].recorded_at
            <= latest.execution_completed_at
            <= latest.recorded_at
            <= observation_checked_at
        ):
            raise RuntimeError("Invalid journal chronology")

        locks = connection.execute(
            """
            SELECT l.acquired_at
            FROM recovery_execution_locks AS l
            JOIN recovery_events AS e
              ON e.event_id = l.event_id
            WHERE l.lock_name = 'GLOBAL_RECOVERY'
              AND l.event_id = ?
              AND e.incident_id = ?
              AND e.incident_status = 'OPEN'
              AND e.failure_type = 'SITE_OUTAGE'
              AND e.status = 'VALIDATING'
            """,
            (
                operation.event_id,
                operation.incident_id,
            ),
        ).fetchall()

        if len(locks) != 1:
            raise RuntimeError("Active recovery lock missing")

        from datetime import datetime

        current_lock = datetime.fromisoformat(
            locks[0][0].replace("Z", "+00:00")
        )

        guard()

        return entries, current_lock

    guard()

    try:
        entries, current_lock = snapshot()

        latest = entries[-1]
        operation = latest.operation

        decision = assess_aws_fencing_freshness(
            requested_at=operation.requested_at,
            dispatched_at=entries[1].recorded_at,
            execution_completed_at=(
                latest.execution_completed_at
            ),
            observation_checked_at=(
                observation_checked_at
            ),
            lock_acquired_at=operation.lock_acquired_at,
            current_lock_acquired_at=current_lock,
        )

        if decision.valid is not True:
            return decision

        confirmed_entries, confirmed_lock = snapshot()

        if (
            confirmed_entries != entries
            or confirmed_lock != current_lock
        ):
            return reject("JOURNAL_CONTEXT_CHANGED")

        guard()

        return assess_aws_fencing_freshness(
            requested_at=operation.requested_at,
            dispatched_at=entries[1].recorded_at,
            execution_completed_at=(
                latest.execution_completed_at
            ),
            observation_checked_at=(
                observation_checked_at
            ),
            lock_acquired_at=operation.lock_acquired_at,
            current_lock_acquired_at=confirmed_lock,
        )

    except Exception:
        guard()
        return reject("JOURNAL_FRESHNESS_UNAVAILABLE")
