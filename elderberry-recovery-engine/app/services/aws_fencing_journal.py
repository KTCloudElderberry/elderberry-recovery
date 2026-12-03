"""Compare durable AWS records with execution journal metadata.

This module provides reconciliation decisions only.
It does not dispatch, retry, verify or mutate infrastructure.
"""

from dataclasses import dataclass
from uuid import UUID

from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionResult,
    FencingExecutionStatus,
)
from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    RecoveryExecutionStage,
)
from app.services.recovery_execution_journal import (
    build_journal_operation,
)


@dataclass(frozen=True)
class AWSJournalDecision:
    reason: str
    polling_candidate: bool = False
    journal_repair_candidate: bool = False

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


def assess_aws_journal(*, record, journal):

    def hold(reason):
        return AWSJournalDecision(reason=reason)

    if type(record) is not dict:
        return hold("INVALID_AWS_RECORD")

    if type(journal) is not JournalEntry:
        return hold("INVALID_JOURNAL_ENTRY")

    try:
        journal = JournalEntry.model_validate(
            journal.model_dump()
        )

        request = FencingRequest.model_validate(
            record["request"]
        )

        operation = journal.operation

        if (
            operation.stage
            is not RecoveryExecutionStage.PRIMARY_FENCING
        ):
            return hold("INVALID_RECOVERY_STAGE")

        expected = build_journal_operation(
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
        )

        if expected != operation:
            return hold("JOURNAL_REQUEST_MISMATCH")

        if (
            record["operation_id"] != request.operation_id
            or record["event_id"] != request.event_id
            or record["incident_id"] != request.incident_id
        ):
            return hold("RECORD_IDENTITY_MISMATCH")

        plan = record["plan"]

        if (
            type(plan) is not dict
            or plan["operation_id"] != request.operation_id
            or plan["nodegroup_arn"] != request.target_id
        ):
            return hold("PLAN_IDENTITY_MISMATCH")

        state = record["state"]

        if state == "RECONCILE_REQUIRED":
            return hold("AWS_RECONCILIATION_REQUIRED")

        if state == "PREPARED":

            if (
                record["update_id"] is not None
                or record["receipt"] is not None
            ):
                return hold("INVALID_PREPARED_RECORD")

            if (
                journal.status
                is JournalStatus.INTENT_RECORDED
                and journal.revision == 0
            ):
                return hold(
                    "PREPARED_REQUIRES_LIVE_AUTHORIZATION"
                )

            if (
                journal.status
                is JournalStatus.DISPATCHING
                and journal.revision == 1
            ):
                return hold("DISPATCH_OUTCOME_UNKNOWN")

            return hold("JOURNAL_STATE_MISMATCH")

        if state != "RECEIPT_RECORDED":
            return hold("UNKNOWN_AWS_RECORD_STATE")

        receipt = record["receipt"]
        update_id = record["update_id"]

        if (
            type(receipt) is not dict
            or type(update_id) is not str
            or str(UUID(update_id)) != update_id
        ):
            return hold("INVALID_RECEIPT")

        reference = "aws:eks:update:" + update_id

        if (
            receipt["update_id"] != update_id
            or receipt["evidence_reference"] != reference
            or receipt["reconcile_required"] is not False
        ):
            return hold("RECEIPT_IDENTITY_MISMATCH")

        result = FencingExecutionResult.model_validate(
            receipt["result"]
        )

        if (
            result.request != request
            or result.executor != "aws:eks-fencing"
            or result.status
                is not FencingExecutionStatus.REQUESTED
        ):
            return hold("INVALID_EXECUTION_RESULT")

        if (
            journal.status is JournalStatus.DISPATCHING
            and journal.revision == 1
        ):
            if result.completed_at < journal.recorded_at:
                return hold("RESULT_PREDATES_DISPATCH")

            return AWSJournalDecision(
                reason="JOURNAL_RESULT_REPAIR_REQUIRED",
                journal_repair_candidate=True,
            )

        if (
            journal.status is JournalStatus.RESULT_RECORDED
            and journal.revision == 2
        ):
            if (
                journal.execution_evidence_reference
                    != reference
                or journal.executor != result.executor
                or journal.execution_completed_at
                    != result.completed_at
                or journal.outcome is None
                or journal.outcome.value
                    != result.status.value
            ):
                return hold("JOURNAL_RESULT_MISMATCH")

            return AWSJournalDecision(
                reason="POLLING_CONTEXT_CANDIDATE",
                polling_candidate=True,
            )

        return hold("JOURNAL_STATE_NOT_ELIGIBLE")

    except (ValueError, TypeError, KeyError, AttributeError):
        return hold("INVALID_PERSISTED_METADATA")
