"""Isolated alternative compute evidence assessment.

Completeness assessment only.

No AWS requests, Kubernetes requests, evidence authentication,
mutation authority or promotion authority are provided.
"""

from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class AlternativeComputeAssessment:
    observed_checks_complete: bool
    reasons: tuple

    @property
    def karpenter_block_confirmed(self):
        return False

    @property
    def alternative_compute_block_confirmed(self):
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
    def lock_release_authorized(self):
        return False


REQUIRED_REQUESTS = {
    "EKS cluster": (
        "eks", "describe_cluster"
    ),
    "EKS nodegroup inventory": (
        "eks", "list_nodegroups"
    ),
    "EKS Fargate inventory": (
        "eks", "list_fargate_profiles"
    ),
    "ASG target inventory": (
        "autoscaling", "describe_auto_scaling_groups"
    ),
    "EC2 cluster-tagged inventory": (
        "ec2", "describe_instances"
    ),
    "ASG Warm Pool": (
        "autoscaling", "describe_warm_pool"
    ),
    "ASG scheduled actions": (
        "autoscaling", "describe_scheduled_actions"
    ),
    "ASG scaling policies": (
        "autoscaling", "describe_policies"
    ),
}


def parse_time(value):
    if type(value) is not str:
        return None

    try:
        result = datetime.fromisoformat(value)

        if result.utcoffset() is None:
            return None

        return result

    except (ValueError, TypeError, OverflowError):
        return None


def assess_alternative_compute(
    *,
    report,
    expected_cluster_arn,
    expected_nodegroup_arn,
    expected_asg_arn,
    max_age_seconds=30,
):
    reasons = []

    def result():
        return AlternativeComputeAssessment(
            observed_checks_complete=not reasons,
            reasons=tuple(reasons),
        )

    if type(report) is not dict:
        reasons.append("INVALID_REPORT")
        return result()

    if (
        type(max_age_seconds) is not int
        or not 1 <= max_age_seconds <= 30
    ):
        reasons.append("INVALID_AGE_POLICY")
        return result()

    now = datetime.now(timezone.utc)

    def fresh(value):
        observed = parse_time(value)

        return (
            observed is not None
            and 0 <= (
                now - observed
            ).total_seconds() <= max_age_seconds
        )

    if not fresh(report.get("collected_at")):
        reasons.append("STALE_OR_INVALID_REPORT")

    identities = (
        ("cluster_arn", expected_cluster_arn),
        ("nodegroup_arn", expected_nodegroup_arn),
        ("asg_arn", expected_asg_arn),
    )

    for field, expected in identities:
        if (
            type(expected) is not str
            or not expected
            or expected != expected.strip()
            or report.get(field) != expected
        ):
            reasons.append(
                field.upper() + "_MISMATCH"
            )

    if report.get("cluster") != "example-eks-cluster":
        reasons.append("CLUSTER_NAME_MISMATCH")

    target = "example-eks-nodegroup"

    if (
        report.get("nodegroup") != target
        or report.get("nodegroups") != [target]
    ):
        reasons.append(
            "UNEXPECTED_NODEGROUP_INVENTORY"
        )

    requests = report.get("requests")

    if type(requests) is not dict:
        requests = {}
        reasons.append("INVALID_REQUEST_INVENTORY")

    for label, expected in REQUIRED_REQUESTS.items():
        record = requests.get(label)

        if type(record) is not dict:
            reasons.append(
                label + ": MISSING_RESPONSE"
            )
            continue

        if (
            record.get("service"),
            record.get("operation"),
        ) != expected:
            reasons.append(
                label + ": OPERATION_MISMATCH"
            )

        if (
            record.get("status") != "SUCCESS"
            or type(record.get("http_status")) is not int
            or record.get("http_status") != 200
        ):
            reasons.append(
                label + ": QUERY_UNCONFIRMED"
            )

        if record.get("pagination_complete") is not True:
            reasons.append(
                label + ": INCOMPLETE_PAGINATION"
            )

        request_id = record.get("request_id")

        if (
            type(request_id) is not str
            or not request_id.strip()
        ):
            reasons.append(
                label + ": REQUEST_ID_MISSING"
            )

        started = parse_time(record.get("started_at"))
        finished = parse_time(record.get("finished_at"))
        collected = parse_time(report.get("collected_at"))

        if (
            started is None
            or finished is None
            or collected is None
            or not fresh(record.get("started_at"))
            or not fresh(record.get("finished_at"))
            or not started <= finished <= collected <= now
        ):
            reasons.append(
                label + ": INVALID_OBSERVATION_TIME"
            )

    if report.get("eks_auto_mode_enabled") is not False:
        reasons.append(
            "EKS_AUTO_MODE_NOT_CONFIRMED_DISABLED"
        )

    profiles = report.get("fargate_profiles")

    if type(profiles) is not list or profiles:
        reasons.append(
            "FARGATE_ABSENCE_UNCONFIRMED"
        )

    for field in (
        "warm_pool_count",
        "scheduled_action_count",
        "scaling_policy_count",
    ):
        value = report.get(field)

        if type(value) is not int or value != 0:
            reasons.append(
                field.upper() + "_NOT_CONFIRMED_ZERO"
            )

    tagged = report.get("cluster_tagged_instances")

    if type(tagged) is not dict:
        reasons.append(
            "TAGGED_INSTANCE_INVENTORY_UNAVAILABLE"
        )

    elif any(
        state != "terminated"
        for state in tagged.values()
    ):
        reasons.append(
            "NONTERMINATED_TAGGED_INSTANCE_PRESENT"
        )

    return result()
