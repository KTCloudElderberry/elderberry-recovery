"""Read-only polling of persisted AWS fencing updates."""

from dataclasses import dataclass
from uuid import UUID
import math
import time

from app.core.recovery_process_lock import RecoveryProcessLock
from app.services.aws_fencing_journal import assess_aws_journal
from app.services.aws_fencing_plan import assess_update


@dataclass(frozen=True)
class AWSFencingPollingDecision:
    reason: str
    update_id: str | None = None
    update_status: str | None = None
    attempts: int = 0
    reconcile_required: bool = False
    verification_candidate: bool = False

    @property
    def dispatch_authorized(self):
        return False

    @property
    def retry_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False

    @property
    def persistent_fence_confirmed(self):
        return False


def _valid_number(value, minimum, maximum):
    return (
        type(value) in (int, float)
        and math.isfinite(value)
        and minimum <= value <= maximum
    )


def poll_update(
    *,
    record,
    journal,
    read_clients,
    process_lock,
    context_guard,
    timeout_seconds=120,
    interval_seconds=5,
    max_attempts=30,
):
    """Poll an existing update without mutation or retry."""

    if type(process_lock) is not RecoveryProcessLock:
        raise ValueError("Invalid process lock")

    if not _valid_number(timeout_seconds, 1, 300):
        raise ValueError("Invalid polling timeout")

    if not _valid_number(interval_seconds, 1, 30):
        raise ValueError("Invalid polling interval")

    if (
        type(max_attempts) is not int
        or not 1 <= max_attempts <= 60
    ):
        raise ValueError("Invalid polling attempt limit")

    if not callable(context_guard):
        raise ValueError("Missing context guard")

    process_lock.assert_owned()

    decision = assess_aws_journal(
        record=record,
        journal=journal,
    )

    if not decision.polling_candidate:
        return AWSFencingPollingDecision(
            reason=decision.reason,
            reconcile_required=True,
        )

    try:
        update_id = record["update_id"]
        nodegroup_name = record["plan"]["nodegroup_name"]

        if (
            type(update_id) is not str
            or str(UUID(update_id)) != update_id
            or UUID(update_id).int == 0
            or type(nodegroup_name) is not str
            or not nodegroup_name
        ):
            raise ValueError("Invalid update identity")

    except (KeyError, TypeError, ValueError):
        return AWSFencingPollingDecision(
            reason="INVALID_POLLING_IDENTITY",
            reconcile_required=True,
        )

    def result(reason, attempts, **kwargs):
        return AWSFencingPollingDecision(
            reason=reason,
            update_id=update_id,
            attempts=attempts,
            **kwargs,
        )

    def context_valid():
        process_lock.assert_owned()

        try:
            valid = context_guard() is True
        except Exception:
            return False

        process_lock.assert_owned()
        return valid

    deadline = time.monotonic() + timeout_seconds
    attempts = 0

    while attempts < max_attempts:

        if time.monotonic() >= deadline:
            return result(
                "POLLING_TIMEOUT",
                attempts,
                reconcile_required=True,
            )

        if not context_valid():
            return result(
                "POLLING_CONTEXT_CHANGED",
                attempts,
                reconcile_required=True,
            )

        if time.monotonic() >= deadline:
            return result(
                "POLLING_TIMEOUT",
                attempts,
                reconcile_required=True,
            )

        attempts += 1

        try:
            response = read_clients.describe_update(
                nodegroup_name=nodegroup_name,
                update_id=update_id,
            )

        except Exception:
            return result(
                "DESCRIBE_UPDATE_FAILED",
                attempts,
                reconcile_required=True,
            )

        if not context_valid():
            return result(
                "POLLING_CONTEXT_CHANGED",
                attempts,
                reconcile_required=True,
            )

        if time.monotonic() >= deadline:
            return result(
                "POLLING_TIMEOUT",
                attempts,
                reconcile_required=True,
            )

        try:
            status_code = response[
                "ResponseMetadata"
            ]["HTTPStatusCode"]

            if (
                type(status_code) is not int
                or status_code != 200
            ):
                raise ValueError("Invalid HTTP status")

            observation = assess_update(
                expected_update_id=update_id,
                response=response,
            )

            status = observation.status

        except Exception:
            return result(
                "INVALID_UPDATE_RESPONSE",
                attempts,
                reconcile_required=True,
            )

        if observation.reconcile_required:
            return result(
                "AWS_UPDATE_RECONCILIATION_REQUIRED",
                attempts,
                update_status=status,
                reconcile_required=True,
            )

        if status == "Successful":

            if (
                observation.completed is not True
                or observation.successful is not True
            ):
                return result(
                    "INCONSISTENT_UPDATE_STATUS",
                    attempts,
                    reconcile_required=True,
                )

            return result(
                "INDEPENDENT_FENCING_VERIFICATION_REQUIRED",
                attempts,
                update_status=status,
                verification_candidate=True,
            )

        if status != "InProgress":
            return result(
                "AWS_UPDATE_UNSUCCESSFUL_OR_UNKNOWN",
                attempts,
                update_status=status,
                reconcile_required=True,
            )

        if attempts >= max_attempts:
            break

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            return result(
                "POLLING_TIMEOUT",
                attempts,
                reconcile_required=True,
            )

        time.sleep(min(interval_seconds, remaining))

    return result(
        "POLLING_LIMIT_REACHED",
        attempts,
        reconcile_required=True,
    )


def poll_persisted_update(
    *,
    aws_repository,
    journal_repository,
    operation_id,
    read_clients,
    process_lock,
    context_guard,
    timeout_seconds=120,
    interval_seconds=5,
    max_attempts=30,
):
    """Reload persisted records and reject context changes."""

    from app.db.aws_fencing_record_repository import (
        AWSFencingRecordRepository,
    )

    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )

    if type(aws_repository) is not AWSFencingRecordRepository:
        raise ValueError("Invalid AWS repository")

    if (
        type(journal_repository)
        is not RecoveryExecutionJournalRepository
    ):
        raise ValueError("Invalid journal repository")

    if type(process_lock) is not RecoveryProcessLock:
        raise ValueError("Invalid process lock")

    if not callable(context_guard):
        raise ValueError("Missing active context guard")

    process_lock.assert_owned()

    record = aws_repository.load(
        operation_id=operation_id
    )

    journal = journal_repository.get_latest(
        operation_id
    )

    def guard():

        process_lock.assert_owned()

        if context_guard() is not True:
            return False

        current_record = aws_repository.load(
            operation_id=operation_id
        )

        current_journal = journal_repository.get_latest(
            operation_id
        )

        process_lock.assert_owned()

        return (
            current_record == record
            and current_journal == journal
        )

    return poll_update(
        record=record,
        journal=journal,
        read_clients=read_clients,
        process_lock=process_lock,
        context_guard=guard,
        timeout_seconds=timeout_seconds,
        interval_seconds=interval_seconds,
        max_attempts=max_attempts,
    )
