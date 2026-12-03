"""Persistent node fencing plan.

Planning only. No AWS transport, mutation authority,
or promotion authority is provided.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID


REGION = "ap-northeast-2"
CLUSTER = "example-eks-cluster"
NODEGROUP = "example-eks-nodegroup"


class PersistentFencingPlanError(ValueError):
    pass


def require(condition, reason):
    if not condition:
        raise PersistentFencingPlanError(reason)


def validate_uuid(value):
    require(
        type(value) is str,
        "INVALID_OPERATION_ID",
    )

    try:
        parsed = UUID(value)
    except ValueError:
        raise PersistentFencingPlanError(
            "INVALID_OPERATION_ID"
        ) from None

    require(
        str(parsed) == value and parsed.int != 0,
        "INVALID_OPERATION_ID",
    )


def validate_text(value):
    require(
        type(value) is str
        and bool(value)
        and value == value.strip(),
        "INVALID_IDENTIFIER",
    )

    return value


def validate_arn(value, service):
    validate_text(value)

    parts = value.split(":", 5)

    require(
        len(parts) == 6
        and parts[0] == "arn"
        and parts[1] == "aws"
        and parts[2] == service
        and parts[3] == REGION
        and len(parts[4]) == 12
        and parts[4].isdigit()
        and bool(parts[5]),
        "INVALID_RESOURCE_ARN",
    )

    return parts


@dataclass(frozen=True)
class PersistentFencingPlan:
    operation_id: str
    cluster_arn: str
    nodegroup_arn: str
    asg_arn: str
    asg_name: str
    original_max_size: int
    original_instance_ids: tuple
    planned_at: datetime

    @property
    def suspend_parameters(self):
        return {
            "AutoScalingGroupName": self.asg_name,
            "ScalingProcesses": ["Launch"],
        }

    @property
    def scale_parameters(self):
        return {
            "clusterName": CLUSTER,
            "nodegroupName": NODEGROUP,
            "scalingConfig": {
                "minSize": 0,
                "maxSize": self.original_max_size,
                "desiredSize": 0,
            },
            "clientRequestToken": self.operation_id,
        }

    @property
    def execution_order(self):
        return (
            "VERIFY_PRECONDITIONS",
            "SUSPEND_ASG_LAUNCH",
            "VERIFY_ASG_LAUNCH_SUSPENDED",
            "SCALE_EKS_TO_ZERO",
            "VERIFY_EKS_UPDATE",
            "VERIFY_PERSISTENT_FENCING",
        )

    @property
    def mutation_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


def build_persistent_fencing_plan(
    *,
    operation_id,
    cluster_arn,
    nodegroup_arn,
    asg_arn,
    asg_name,
    original_max_size,
    original_instance_ids,
    observed_at,
):
    validate_uuid(operation_id)

    cluster = validate_arn(cluster_arn, "eks")
    nodegroup = validate_arn(nodegroup_arn, "eks")
    asg = validate_arn(asg_arn, "autoscaling")

    require(
        cluster[4] == nodegroup[4] == asg[4],
        "AWS_ACCOUNT_MISMATCH",
    )

    require(
        cluster[5] == "cluster/" + CLUSTER,
        "CLUSTER_IDENTITY_MISMATCH",
    )

    prefix = (
        "nodegroup/" + CLUSTER + "/" + NODEGROUP + "/"
    )

    require(
        nodegroup[5].startswith(prefix)
        and bool(nodegroup[5][len(prefix):])
        and "/" not in nodegroup[5][len(prefix):],
        "NODEGROUP_IDENTITY_MISMATCH",
    )

    validate_text(asg_name)

    asg_resource = asg[5].split(":", 2)

    require(
        len(asg_resource) == 3
        and asg_resource[0] == "autoScalingGroup"
        and bool(asg_resource[1])
        and asg_resource[2]
            == "autoScalingGroupName/" + asg_name,
        "ASG_IDENTITY_MISMATCH",
    )

    require(
        type(original_max_size) is int
        and original_max_size == 2,
        "UNEXPECTED_MAX_SIZE",
    )

    require(
        type(original_instance_ids) is tuple
        and len(original_instance_ids) == 2,
        "UNEXPECTED_INSTANCE_INVENTORY",
    )

    import re

    for instance_id in original_instance_ids:
        require(
            type(instance_id) is str
            and re.fullmatch(
                r"i-(?:[0-9a-f]{8}|[0-9a-f]{17})",
                instance_id,
            ) is not None,
            "INVALID_INSTANCE_ID",
        )

    require(
        len(set(original_instance_ids))
        == len(original_instance_ids),
        "DUPLICATE_INSTANCE",
    )

    require(
        type(observed_at) is datetime
        and observed_at.utcoffset() is not None,
        "INVALID_OBSERVATION_TIME",
    )

    now = datetime.now(timezone.utc)

    require(
        0 <= (now - observed_at).total_seconds() <= 30,
        "STALE_OR_FUTURE_OBSERVATION",
    )

    return PersistentFencingPlan(
        operation_id=operation_id,
        cluster_arn=cluster_arn,
        nodegroup_arn=nodegroup_arn,
        asg_arn=asg_arn,
        asg_name=asg_name,
        original_max_size=original_max_size,
        original_instance_ids=tuple(
            sorted(original_instance_ids)
        ),
        planned_at=now,
    )
