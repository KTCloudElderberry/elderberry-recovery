"""AWS fencing planning and observation assessment.

No AWS mutation transport or promotion authorization.
"""

from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
import hashlib
import json

from app.models.primary_fencing import FencingRequest

from app.services.aws_resource_discovery import (
    ClusterIdentity,
    NodeGroupObservation,
    InstanceObservation,
    ASGObservation,
    REGION,
    CLUSTER,
)

MAX_AGE = timedelta(seconds=30)


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def fresh(value):
    require(
        isinstance(value, datetime)
        and value.utcoffset() is not None,
        "INVALID_TIMESTAMP",
    )

    age = datetime.now(timezone.utc) - value

    require(
        timedelta(0) <= age <= MAX_AGE,
        "STALE_OR_FUTURE_TIMESTAMP",
    )


@dataclass(frozen=True)
class AWSFencingPlan:
    operation_id: str
    cluster_arn: str
    cluster_created_at: datetime
    nodegroup_arn: str
    nodegroup_name: str
    original_max_size: int
    original_instance_ids: tuple
    asg_names: tuple
    client_request_token: str
    planned_at: datetime

    @property
    def parameters(self):
        return {
            "clusterName": CLUSTER,
            "nodegroupName": self.nodegroup_name,
            "scalingConfig": {
                "minSize": 0,
                "maxSize": self.original_max_size,
                "desiredSize": 0,
            },
            "clientRequestToken":
                self.client_request_token,
        }

    @property
    def dispatch_authorized(self):
        return False


@dataclass(frozen=True)
class AWSUpdateObservation:
    update_id: str
    status: str
    completed: bool
    successful: bool
    reconcile_required: bool


@dataclass(frozen=True)
class AWSFencingAssessment:
    capacity_zero_observed: bool
    original_instances_terminated: bool
    asg_empty_observed: bool
    reason: str

    @property
    def persistent_fence_confirmed(self):
        return False

    @property
    def write_block_confirmed(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


def validate_identity(cluster, nodegroup):
    require(
        type(cluster) is ClusterIdentity
        and type(nodegroup) is NodeGroupObservation,
        "INVALID_RESOURCE_TYPE",
    )

    require(
        cluster.name == CLUSTER,
        "CLUSTER_NAME_MISMATCH",
    )

    parts = cluster.arn.split(":", 5)

    require(
        len(parts) == 6
        and parts[:4] == [
            "arn", "aws", "eks", REGION
        ]
        and len(parts[4]) == 12
        and parts[4].isdigit()
        and parts[5] == "cluster/" + CLUSTER,
        "INVALID_CLUSTER_ARN",
    )

    prefix = (
        ":".join(parts[:5])
        + ":nodegroup/" + CLUSTER
        + "/" + nodegroup.name + "/"
    )

    require(
        bool(nodegroup.name)
        and "/" not in nodegroup.name
        and nodegroup.arn.startswith(prefix)
        and bool(nodegroup.arn[len(prefix):]),
        "NODEGROUP_IDENTITY_MISMATCH",
    )

    require(
        isinstance(cluster.created_at, datetime)
        and cluster.created_at.utcoffset() is not None
        and cluster.created_at
        <= datetime.now(timezone.utc),
        "INVALID_CLUSTER_CREATION",
    )

    require(
        cluster.status == "ACTIVE"
        and nodegroup.status == "ACTIVE",
        "RESOURCE_NOT_ACTIVE",
    )

    values = (
        nodegroup.min_size,
        nodegroup.max_size,
        nodegroup.desired_size,
    )

    require(
        all(type(v) is int and v >= 0 for v in values)
        and nodegroup.max_size > 0
        and nodegroup.min_size
        <= nodegroup.desired_size
        <= nodegroup.max_size,
        "INVALID_CAPACITY",
    )


def validate_membership(nodegroup, instances, asgs):
    require(
        type(instances) is tuple
        and type(asgs) is tuple
        and all(
            type(item) is InstanceObservation
            for item in instances
        )
        and all(
            type(item) is ASGObservation
            for item in asgs
        ),
        "INVALID_OBSERVATION_TYPE",
    )

    require(
        bool(nodegroup.asg_names)
        and len(nodegroup.asg_names)
        == len(set(nodegroup.asg_names)),
        "INVALID_EXPECTED_ASG",
    )

    names = tuple(item.name for item in asgs)

    require(
        len(names) == len(set(names))
        and set(names) == set(nodegroup.asg_names),
        "ASG_IDENTITY_MISMATCH",
    )

    for item in asgs:
        require(
            all(
                type(value) is int and value >= 0
                for value in (
                    item.min_size,
                    item.max_size,
                    item.desired_capacity,
                )
            )
            and item.min_size
            <= item.desired_capacity
            <= item.max_size,
            "INVALID_ASG_CAPACITY",
        )

    ids = tuple(
        item.instance_id for item in instances
    )

    require(
        len(ids) == len(set(ids)),
        "DUPLICATE_EC2_INSTANCE",
    )

    require(
        all(
            item.state in {
                "pending", "running",
                "shutting-down", "terminated",
                "stopping", "stopped",
            }
            for item in instances
        ),
        "UNKNOWN_EC2_STATE",
    )

    asg_ids = tuple(
        instance_id
        for item in asgs
        for instance_id, _ in item.instances
    )

    require(
        len(asg_ids) == len(set(asg_ids)),
        "DUPLICATE_ASG_INSTANCE",
    )

    require(
        {
            item.instance_id
            for item in instances
            if item.state != "terminated"
        } == set(asg_ids),
        "EC2_ASG_MEMBERSHIP_MISMATCH",
    )

    require(
        sum(
            item.desired_capacity for item in asgs
        ) == nodegroup.desired_size,
        "EKS_ASG_CAPACITY_MISMATCH",
    )


def build_fencing_plan(
    *,
    request,
    approved_nodegroup_arn,
    cluster,
    nodegroup,
    instances,
    asgs,
    observed_at,
):
    require(
        type(request) is FencingRequest,
        "INVALID_REQUEST",
    )

    request = FencingRequest.model_validate(
        request.model_dump()
    )

    fresh(request.requested_at)
    fresh(observed_at)

    require(
        observed_at >= request.requested_at,
        "OBSERVATION_PREDATES_REQUEST",
    )

    validate_identity(cluster, nodegroup)

    require(
        type(approved_nodegroup_arn) is str
        and request.target_id
        == approved_nodegroup_arn
        == nodegroup.arn,
        "TARGET_NOT_APPROVED",
    )

    validate_membership(
        nodegroup, instances, asgs
    )

    require(
        nodegroup.desired_size > 0,
        "ALREADY_ZERO_RECONCILE_REQUIRED",
    )

    require(
        sum(
            item.state == "running"
            for item in instances
        ) == nodegroup.desired_size,
        "RUNNING_CAPACITY_MISMATCH",
    )

    require(
        all(
            item.state in {"running", "terminated"}
            for item in instances
        ),
        "TRANSITIONAL_INSTANCE_STATE",
    )

    require(
        all(
            state == "InService"
            for item in asgs
            for _, state in item.instances
        ),
        "TRANSITIONAL_ASG_STATE",
    )

    material = json.dumps(
        [
            str(request.event_id),
            str(request.incident_id),
            str(request.operation_id),
            cluster.arn,
            cluster.created_at.astimezone(
                timezone.utc
            ).isoformat(),
            nodegroup.arn,
            nodegroup.max_size,
        ],
        separators=(",", ":"),
        ensure_ascii=True,
    )

    token = hashlib.sha256(
        material.encode("utf-8")
    ).hexdigest()

    return AWSFencingPlan(
        operation_id=request.operation_id,
        cluster_arn=cluster.arn,
        cluster_created_at=cluster.created_at,
        nodegroup_arn=nodegroup.arn,
        nodegroup_name=nodegroup.name,
        original_max_size=nodegroup.max_size,
        original_instance_ids=tuple(sorted(
            item.instance_id
            for item in instances
            if item.state != "terminated"
        )),
        asg_names=tuple(sorted(nodegroup.asg_names)),
        client_request_token=token,
        planned_at=datetime.now(timezone.utc),
    )


def assess_update(*, expected_update_id, response):
    require(
        type(expected_update_id) is str
        and bool(expected_update_id.strip()),
        "INVALID_UPDATE_ID",
    )

    require(
        type(response) is dict
        and type(response.get("update")) is dict,
        "INVALID_UPDATE_RESPONSE",
    )

    update = response["update"]

    require(
        update.get("id") == expected_update_id,
        "UPDATE_ID_MISMATCH",
    )

    require(
        update.get("type") == "ConfigUpdate",
        "UPDATE_TYPE_MISMATCH",
    )

    status = update.get("status")

    require(
        status in {
            "InProgress", "Successful",
            "Failed", "Cancelled",
        },
        "UNKNOWN_UPDATE_STATUS",
    )

    errors = update.get("errors")

    require(
        type(errors) is list,
        "INVALID_UPDATE_ERRORS",
    )

    successful = (
        status == "Successful"
        and not errors
    )

    return AWSUpdateObservation(
        update_id=expected_update_id,
        status=status,
        completed=status != "InProgress",
        successful=successful,
        reconcile_required=(
            status in {"Failed", "Cancelled"}
            or bool(errors)
        ),
    )


def assess_fencing(
    *,
    plan,
    cluster,
    nodegroup,
    instances,
    asgs,
    observed_at,
):
    require(
        type(plan) is AWSFencingPlan,
        "INVALID_FENCING_PLAN",
    )

    fresh(observed_at)

    require(
        observed_at >= plan.planned_at,
        "OBSERVATION_PREDATES_PLAN",
    )

    validate_identity(cluster, nodegroup)

    require(
        cluster.arn == plan.cluster_arn
        and cluster.created_at
        == plan.cluster_created_at,
        "CLUSTER_GENERATION_CHANGED",
    )

    require(
        nodegroup.arn == plan.nodegroup_arn
        and nodegroup.name == plan.nodegroup_name
        and tuple(sorted(nodegroup.asg_names))
        == plan.asg_names,
        "FENCING_TARGET_CHANGED",
    )

    validate_membership(
        nodegroup, instances, asgs
    )

    zero = (
        nodegroup.min_size == 0
        and nodegroup.desired_size == 0
        and all(
            item.min_size == 0
            and item.desired_capacity == 0
            for item in asgs
        )
    )

    states = {
        item.instance_id: item.state
        for item in instances
    }

    terminated = (
        bool(plan.original_instance_ids)
        and all(
            states.get(instance_id) == "terminated"
            for instance_id
            in plan.original_instance_ids
        )
        and all(
            state == "terminated"
            for state in states.values()
        )
    )

    empty = bool(asgs) and all(
        not item.instances for item in asgs
    )

    reason = (
        "PERSISTENT_FENCE_EVIDENCE_REQUIRED"
        if zero and terminated and empty
        else "FENCING_NOT_CONFIRMED"
    )

    return AWSFencingAssessment(
        capacity_zero_observed=zero,
        original_instances_terminated=terminated,
        asg_empty_observed=empty,
        reason=reason,
    )


def build_live_fencing_plan(
    *,
    request,
    session,
):
    """Build a fresh plan using read-only AWS observations.

    This function grants no infrastructure mutation authority.
    """

    import json
    from pathlib import Path
    from datetime import datetime, timezone

    from app.services.aws_client_factory import (
        create_aws_read_clients,
    )

    require(
        type(request) is FencingRequest,
        "INVALID_REQUEST",
    )

    request = FencingRequest.model_validate(
        request.model_dump()
    )

    fresh(request.requested_at)

    baseline_path = (
        Path(__file__).resolve().parents[2]
        / "runtime"
        / "aws-live-baseline-20261126T102505735927Z.json"
    )

    require(
        baseline_path.is_file()
        and not baseline_path.is_symlink(),
        "TRUSTED_BASELINE_UNAVAILABLE",
    )

    baseline = json.loads(
        baseline_path.read_text()
    )

    require(
        baseline["cluster_name"] == "example-eks-cluster"
        and baseline["nodegroup_name"]
        == "example-eks-nodegroup"
        and baseline["promotion_authorized"] is False
        and baseline["persistent_fencing_verified"] is False,
        "INVALID_TRUSTED_BASELINE",
    )

    target = baseline["nodegroup_arn"]

    require(
        request.target_id == target,
        "TARGET_NOT_APPROVED",
    )

    with create_aws_read_clients(
        session=session
    ) as clients:

        discovery = clients.discovery()

        cluster = discovery.cluster()

        matches = [
            item for item in discovery.nodegroups()
            if item.arn == target
        ]

        require(
            len(matches) == 1,
            "TARGET_NOT_UNIQUE",
        )

        nodegroup = matches[0]

        require(
            nodegroup.name == baseline["nodegroup_name"],
            "NODEGROUP_IDENTITY_MISMATCH",
        )

        require(
            nodegroup.min_size == 0
            and nodegroup.max_size == 2
            and nodegroup.desired_size == 2,
            "UNEXPECTED_ORIGINAL_SCALING",
        )

        instances = discovery.instances(nodegroup)

        asgs = discovery.autoscaling_groups(nodegroup)

        observed_at = datetime.now(timezone.utc)

        plan = build_fencing_plan(
            request=request,
            approved_nodegroup_arn=target,
            cluster=cluster,
            nodegroup=nodegroup,
            instances=instances,
            asgs=asgs,
            observed_at=observed_at,
        )

        require(
            plan.operation_id == request.operation_id
            and plan.nodegroup_arn == target,
            "PLAN_IDENTITY_MISMATCH",
        )

        fresh(request.requested_at)

        return plan
