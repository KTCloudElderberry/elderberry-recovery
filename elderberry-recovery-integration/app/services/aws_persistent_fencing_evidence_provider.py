"""Persistent fencing evidence integration.

Observation assessment only.
No transport, journal mutation, or recovery authority.
"""

from dataclasses import dataclass

from app.services.aws_persistent_fencing_plan import (
    PersistentFencingPlan,
)
from app.services.aws_persistent_fencing_readback import (
    assess_aws_readback,
)
from app.services.aws_alternative_compute_evidence import (
    assess_alternative_compute,
)


@dataclass(frozen=True)
class IntegratedFencingAssessment:
    aws_conditions_complete: bool
    alternative_observations_complete: bool
    reasons: tuple

    @property
    def evidence_complete(self):
        return False

    @property
    def durable_execution_confirmed(self):
        return False

    @property
    def persistent_fence_confirmed(self):
        return False

    @property
    def fencing_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def mutation_authorized(self):
        return False

    @property
    def retry_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False

    @property
    def status(self):
        return "HOLD"


def assess_integrated_fencing_evidence(
    *,
    plan,
    observed_at,
    expected_update_id,
    eks_update,
    eks_nodegroup,
    asg_response,
    ec2_response,
    warm_pool_response,
    alternative_report,
):
    if type(plan) is not PersistentFencingPlan:
        return IntegratedFencingAssessment(
            False,
            False,
            ("INVALID_PLAN",),
        )

    reasons = []
    aws_complete = False
    alternative_complete = False

    try:
        aws = assess_aws_readback(
            plan=plan,
            observed_at=observed_at,
            expected_update_id=expected_update_id,
            eks_update=eks_update,
            eks_nodegroup=eks_nodegroup,
            asg_response=asg_response,
            ec2_response=ec2_response,
            warm_pool_response=warm_pool_response,
        )

        aws_complete = (
            aws.aws_conditions_complete is True
            and aws.reasons == ()
        )

        reasons.extend(
            "AWS:" + reason
            for reason in aws.reasons
        )

        if not aws_complete and not aws.reasons:
            reasons.append(
                "AWS:INCOMPLETE_OBSERVATION"
            )

    except Exception:
        aws_complete = False
        reasons.append(
            "AWS:OBSERVATION_VALIDATION_FAILED"
        )

    try:
        alternative = assess_alternative_compute(
            report=alternative_report,
            expected_cluster_arn=plan.cluster_arn,
            expected_nodegroup_arn=plan.nodegroup_arn,
            expected_asg_arn=plan.asg_arn,
        )

        alternative_complete = (
            alternative.observed_checks_complete is True
            and alternative.reasons == ()
        )

        reasons.extend(
            "ALTERNATIVE:" + reason
            for reason in alternative.reasons
        )

        if not alternative_complete and not alternative.reasons:
            reasons.append(
                "ALTERNATIVE:INCOMPLETE_OBSERVATION"
            )

    except Exception:
        alternative_complete = False
        reasons.append(
            "ALTERNATIVE:OBSERVATION_VALIDATION_FAILED"
        )

    reasons.extend((
        "DURABLE_EXECUTION_NOT_VERIFIED",
        "EVIDENCE_AUTHENTICITY_NOT_ESTABLISHED",
        "PERSISTENT_FENCING_INTERLOCK_REQUIRED",
    ))

    return IntegratedFencingAssessment(
        aws_conditions_complete=aws_complete,
        alternative_observations_complete=alternative_complete,
        reasons=tuple(reasons),
    )
