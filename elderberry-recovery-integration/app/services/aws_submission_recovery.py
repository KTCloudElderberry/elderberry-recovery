
"""Conservative AWS submission recovery assessment.

This module does not submit, retry, repair,
or authorize an infrastructure mutation.
"""

from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class SubmissionRecoveryDecision:

    reason: str
    update_id: str | None = None
    receipt_repair_candidate: bool = False
    journal_review_required: bool = False
    hold_required: bool = True

    @property
    def retry_authorized(self):
        return False

    @property
    def live_mutation_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


def _valid_uuid(value):

    if type(value) is not str:
        return False

    try:
        parsed = UUID(value)
        return str(parsed) == value and parsed.int != 0

    except ValueError:
        return False


def assess_submission_recovery(
    *,
    operation_id,
    guard_record,
    aws_record,
):

    def blocked(reason):

        return SubmissionRecoveryDecision(
            reason=reason
        )

    if not _valid_uuid(operation_id):
        return blocked("INVALID_OPERATION_ID")

    if type(guard_record) is not dict:
        return blocked("SUBMISSION_RECORD_MISSING")

    if type(aws_record) is not dict:
        return blocked("AWS_RECORD_MISSING")

    if (
        guard_record.get("retry_authorized") is not False
        or guard_record.get(
            "live_mutation_authorized"
        ) is not False
    ):
        return blocked("INVALID_GUARD_AUTHORITY")

    request = aws_record.get("request")
    plan = aws_record.get("plan")

    if (
        type(request) is not dict
        or type(plan) is not dict
        or request.get("operation_id") != operation_id
        or plan.get("operation_id") != operation_id
    ):
        return blocked("OPERATION_IDENTITY_MISMATCH")

    guard_state = guard_record.get("state")
    aws_state = aws_record.get("state")

    guard_update = guard_record.get("update_id")
    aws_update = aws_record.get("update_id")

    if guard_state == "RECONCILE_REQUIRED":
        return blocked("RECONCILIATION_REQUIRED")

    if aws_state == "RECONCILE_REQUIRED":
        return blocked("AWS_OUTCOME_UNKNOWN")

    if guard_state == "SUBMISSION_STARTED":

        if guard_update is not None:
            return blocked("INVALID_STARTED_RECORD")

        if aws_state == "PREPARED":
            return blocked("SUBMISSION_OUTCOME_UNKNOWN")

    elif guard_state == "RECEIPT_CONFIRMED":

        if not _valid_uuid(guard_update):
            return blocked("INVALID_GUARD_UPDATE_ID")

    else:
        return blocked("INVALID_SUBMISSION_STATE")

    if aws_state != "RECEIPT_RECORDED":
        return blocked("AWS_RECEIPT_NOT_ESTABLISHED")

    if not _valid_uuid(aws_update):
        return blocked("INVALID_AWS_UPDATE_ID")

    receipt = aws_record.get("receipt")

    if type(receipt) is not dict:
        return blocked("INVALID_RECEIPT")

    if receipt.get("update_id") != aws_update:
        return blocked("RECEIPT_UPDATE_ID_MISMATCH")

    if receipt.get("reconcile_required") is not False:
        return blocked("RECEIPT_RECONCILIATION_REQUIRED")

    if receipt.get("evidence_reference") != (
        "aws:eks:update:" + aws_update
    ):
        return blocked("INVALID_RECEIPT_REFERENCE")

    result = receipt.get("result")

    if type(result) is not dict:
        return blocked("INVALID_EXECUTION_RESULT")

    if result.get("status") != "REQUESTED":
        return blocked("EXECUTION_NOT_ESTABLISHED")

    if result.get("executor") != "aws:eks-fencing":
        return blocked("EXECUTOR_MISMATCH")

    if result.get("request") != request:
        return blocked("RECEIPT_REQUEST_MISMATCH")

    if guard_state == "SUBMISSION_STARTED":

        return SubmissionRecoveryDecision(
            reason="RECEIPT_CONFIRMATION_REPAIR_CANDIDATE",
            update_id=aws_update,
            receipt_repair_candidate=True,
            journal_review_required=True,
        )

    if guard_update != aws_update:
        return blocked("UPDATE_ID_MISMATCH")

    return SubmissionRecoveryDecision(
        reason="JOURNAL_REVIEW_REQUIRED",
        update_id=aws_update,
        journal_review_required=True,
    )
