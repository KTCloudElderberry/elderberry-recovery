"""Isolated persistent-fencing evidence policy.

This policy checks evidence completeness only.
It does not authenticate evidence, perform AWS requests,
or authorize recovery operations.
"""

from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class PersistentFencingEvidence:
    operation_id: str
    cluster_arn: str
    nodegroup_arn: str
    asg_arn: str

    observed_at: datetime

    eks_update_succeeded: bool
    eks_capacity_zero: bool
    asg_capacity_zero: bool
    asg_launch_suspended: bool
    original_instances_terminated: bool
    replacement_instances_absent: bool
    warm_pool_empty: bool
    karpenter_block_confirmed: bool
    alternative_compute_block_confirmed: bool
    resource_identity_confirmed: bool
    durable_execution_confirmed: bool


@dataclass(frozen=True)
class PersistentFencingAssessment:
    evidence_complete: bool
    reasons: tuple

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
    def lock_release_authorized(self):
        return False


REQUIRED_CONDITIONS = (
    "eks_update_succeeded",
    "eks_capacity_zero",
    "asg_capacity_zero",
    "asg_launch_suspended",
    "original_instances_terminated",
    "replacement_instances_absent",
    "warm_pool_empty",
    "karpenter_block_confirmed",
    "alternative_compute_block_confirmed",
    "resource_identity_confirmed",
    "durable_execution_confirmed",
)


def assess_persistent_fencing(
    *,
    evidence,
    expected_operation_id,
    expected_cluster_arn,
    expected_nodegroup_arn,
    expected_asg_arn,
    max_age_seconds=30,
):
    reasons = []

    def blocked(reason):
        return PersistentFencingAssessment(
            evidence_complete=False,
            reasons=(reason,),
        )

    if type(evidence) is not PersistentFencingEvidence:
        return blocked("INVALID_EVIDENCE_TYPE")

    if (
        type(max_age_seconds) is not int
        or not 1 <= max_age_seconds <= 30
    ):
        return blocked("INVALID_AGE_POLICY")

    identities = (
        ("operation_id", expected_operation_id),
        ("cluster_arn", expected_cluster_arn),
        ("nodegroup_arn", expected_nodegroup_arn),
        ("asg_arn", expected_asg_arn),
    )

    for field, expected in identities:
        actual = getattr(evidence, field)

        if (
            type(expected) is not str
            or not expected
            or expected != expected.strip()
            or type(actual) is not str
            or actual != expected
        ):
            reasons.append(
                field.upper() + "_MISMATCH"
            )

    observed = evidence.observed_at

    if (
        type(observed) is not datetime
        or observed.utcoffset() is None
    ):
        reasons.append("INVALID_OBSERVATION_TIME")
    else:
        age = (
            datetime.now(timezone.utc) - observed
        ).total_seconds()

        if not 0 <= age <= max_age_seconds:
            reasons.append("STALE_OR_FUTURE_EVIDENCE")

    for condition in REQUIRED_CONDITIONS:
        if getattr(evidence, condition) is not True:
            reasons.append(
                condition.upper() + "_UNCONFIRMED"
            )

    return PersistentFencingAssessment(
        evidence_complete=not reasons,
        reasons=tuple(reasons),
    )
