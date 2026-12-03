"""Validate AWS fencing submission response metadata.

No infrastructure transport or execution authority.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from uuid import UUID

from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionResult,
    FencingExecutionStatus,
)
from app.services.aws_fencing_plan import (
    AWSFencingPlan,
    assess_update,
)

EXECUTOR = "aws:eks-fencing"
MAX_AGE = timedelta(seconds=30)


@dataclass(frozen=True)
class AWSSubmissionReceipt:
    result: FencingExecutionResult
    update_id: str | None
    evidence_reference: str | None
    reconcile_required: bool

    @property
    def retry_allowed(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False


def parse_submission_response(
    *,
    request,
    plan,
    response,
    dispatch_recorded_at,
):
    if type(request) is not FencingRequest:
        raise ValueError("INVALID_REQUEST")

    request = FencingRequest.model_validate(
        request.model_dump()
    )

    if type(plan) is not AWSFencingPlan:
        raise ValueError("INVALID_PLAN")

    if (
        plan.operation_id != request.operation_id
        or plan.nodegroup_arn != request.target_id
    ):
        raise ValueError("PLAN_REQUEST_MISMATCH")

    now = datetime.now(timezone.utc)

    for value in (
        plan.planned_at,
        dispatch_recorded_at,
    ):
        if (
            not isinstance(value, datetime)
            or value.utcoffset() is None
        ):
            raise ValueError("INVALID_TIMESTAMP")

    if not (
        request.requested_at
        <= plan.planned_at
        <= dispatch_recorded_at
        <= now
    ):
        raise ValueError("INVALID_CHRONOLOGY")

    def unknown(reason):
        return AWSSubmissionReceipt(
            result=FencingExecutionResult(
                request=request,
                status=FencingExecutionStatus.UNKNOWN,
                executor=EXECUTOR,
                completed_at=now,
                reason=reason,
            ),
            update_id=None,
            evidence_reference=None,
            reconcile_required=True,
        )

    try:
        if type(response) is not dict:
            return unknown("INVALID_AWS_RESPONSE")

        metadata = response.get("ResponseMetadata")

        if (
            type(metadata) is not dict
            or type(
                metadata.get("HTTPStatusCode")
            ) is not int
            or metadata["HTTPStatusCode"] != 200
        ):
            return unknown("INVALID_HTTP_RESPONSE")

        update = response.get("update")

        if type(update) is not dict:
            return unknown("MISSING_UPDATE")

        update_id = update.get("id")

        if (
            type(update_id) is not str
            or str(UUID(update_id)) != update_id
        ):
            return unknown("INVALID_UPDATE_ID")

        observation = assess_update(
            expected_update_id=update_id,
            response=response,
        )

    except (ValueError, TypeError, KeyError):
        return unknown("INVALID_UPDATE_METADATA")

    reference = "aws:eks:update:" + update_id

    if (
        now - request.requested_at > MAX_AGE
        or observation.reconcile_required
    ):
        status = FencingExecutionStatus.UNKNOWN
        reason = "AWS_UPDATE_RECONCILIATION_REQUIRED"
        reconcile = True
    else:
        status = FencingExecutionStatus.REQUESTED
        reason = "AWS_UPDATE_ACCEPTED_NOT_VERIFIED"
        reconcile = False

    return AWSSubmissionReceipt(
        result=FencingExecutionResult(
            request=request,
            status=status,
            executor=EXECUTOR,
            completed_at=now,
            reason=reason,
        ),
        update_id=update_id,
        evidence_reference=reference,
        reconcile_required=reconcile,
    )
