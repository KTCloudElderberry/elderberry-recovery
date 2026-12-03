"""Read-only AWS resource discovery.

Discovery results are observations, not fencing authorization.
No infrastructure mutation is implemented in this module.
"""

from dataclasses import dataclass
from datetime import datetime, timezone


REGION = "ap-northeast-2"
CLUSTER = "example-eks-cluster"

EXPECTED_TAGS = (
    ("elbv2.k8s.aws/cluster", CLUSTER),
    ("ingress.k8s.aws/stack", "coupon/coupon"),
)

MAX_PAGES = 100


class DiscoveryError(RuntimeError):
    """Incomplete or inconsistent AWS discovery."""


def require(condition, reason):
    if not condition:
        raise DiscoveryError(reason)


def text(value):
    require(
        type(value) is str
        and bool(value)
        and value == value.strip(),
        "INVALID_IDENTIFIER",
    )
    return value


def integer(value):
    require(
        type(value) is int and value >= 0,
        "INVALID_CAPACITY",
    )
    return value


def paginate(
    method, key, request_token,
    response_token, **kwargs
):
    result = []
    token = None
    seen = set()

    for _ in range(MAX_PAGES):
        params = dict(kwargs)

        if token is not None:
            params[request_token] = token

        response = method(**params)

        require(
            type(response) is dict,
            "INVALID_RESPONSE",
        )

        items = response.get(key)

        require(
            type(items) is list,
            "INVALID_RESPONSE_ITEMS",
        )

        result.extend(items)

        token = response.get(response_token)

        if token is None or token == "":
            return result

        text(token)

        require(
            token not in seen,
            "REPEATED_PAGINATION_TOKEN",
        )

        seen.add(token)

    raise DiscoveryError("PAGINATION_LIMIT")


@dataclass(frozen=True)
class ClusterIdentity:
    name: str
    arn: str
    created_at: datetime
    status: str


@dataclass(frozen=True)
class NodeGroupObservation:
    name: str
    arn: str
    status: str
    min_size: int
    max_size: int
    desired_size: int
    asg_names: tuple


@dataclass(frozen=True)
class InstanceObservation:
    instance_id: str
    state: str
    availability_zone: str


@dataclass(frozen=True)
class ASGObservation:
    name: str
    min_size: int
    max_size: int
    desired_capacity: int
    instances: tuple


@dataclass(frozen=True)
class TargetGroupObservation:
    arn: str
    name: str
    target_type: str
    health_states: tuple


@dataclass(frozen=True)
class LoadBalancerObservation:
    arn: str
    name: str
    state: str
    target_groups: tuple


class AWSResourceDiscovery:

    def __init__(
        self, *, eks, ec2, elbv2,
        autoscaling=None
    ):
        self._eks = eks
        self._ec2 = ec2
        self._elbv2 = elbv2
        self._autoscaling = autoscaling

    def cluster(self):
        data = self._eks.describe_cluster(
            name=CLUSTER
        )["cluster"]

        require(
            data.get("name") == CLUSTER,
            "CLUSTER_NAME_MISMATCH",
        )

        arn = text(data.get("arn"))

        parts = arn.split(":", 5)

        require(
            len(parts) == 6
            and parts[0] == "arn"
            and parts[1] == "aws"
            and parts[2] == "eks"
            and parts[3] == REGION
            and parts[4].isdigit()
            and len(parts[4]) == 12
            and parts[5] == "cluster/" + CLUSTER,
            "CLUSTER_ARN_MISMATCH",
        )

        created = data.get("createdAt")

        require(
            isinstance(created, datetime)
            and created.utcoffset() is not None
            and created <= datetime.now(timezone.utc),
            "INVALID_CLUSTER_CREATION_TIME",
        )

        return ClusterIdentity(
            name=CLUSTER,
            arn=arn,
            created_at=created,
            status=text(data.get("status")),
        )

    def nodegroups(self):
        names = paginate(
            self._eks.list_nodegroups,
            "nodegroups",
            "nextToken",
            "nextToken",
            clusterName=CLUSTER,
        )

        names = [text(name) for name in names]

        require(
            len(names) == len(set(names)),
            "DUPLICATE_NODEGROUP",
        )

        result = []

        for name in sorted(names):
            group = self._eks.describe_nodegroup(
                clusterName=CLUSTER,
                nodegroupName=name,
            )["nodegroup"]

            require(
                group.get("clusterName") == CLUSTER
                and group.get("nodegroupName") == name,
                "NODEGROUP_IDENTITY_MISMATCH",
            )

            arn = text(group.get("nodegroupArn"))

            parts = arn.split(":", 5)

            require(
                len(parts) == 6
                and parts[0] == "arn"
                and parts[1] == "aws"
                and parts[2] == "eks"
                and parts[3] == REGION
                and parts[4].isdigit()
                and len(parts[4]) == 12
                and parts[5].startswith(
                    "nodegroup/" + CLUSTER
                    + "/" + name + "/"
                ),
                "NODEGROUP_ARN_MISMATCH",
            )

            scaling = group["scalingConfig"]

            minimum = integer(scaling.get("minSize"))
            maximum = integer(scaling.get("maxSize"))
            desired = integer(scaling.get("desiredSize"))

            require(
                minimum <= desired <= maximum,
                "INCONSISTENT_NODEGROUP_CAPACITY",
            )

            asgs = tuple(sorted(
                text(item.get("name"))
                for item in group["resources"][
                    "autoScalingGroups"
                ]
            ))

            require(
                len(asgs) == len(set(asgs)),
                "DUPLICATE_ASG",
            )

            result.append(NodeGroupObservation(
                name=name,
                arn=arn,
                status=text(group.get("status")),
                min_size=minimum,
                max_size=maximum,
                desired_size=desired,
                asg_names=asgs,
            ))

        return tuple(result)

    def instances(self, nodegroup):
        require(
            type(nodegroup) is NodeGroupObservation,
            "INVALID_NODEGROUP_OBSERVATION",
        )

        reservations = paginate(
            self._ec2.describe_instances,
            "Reservations",
            "NextToken",
            "NextToken",
            Filters=[
                {
                    "Name": "tag:eks:cluster-name",
                    "Values": [CLUSTER],
                },
                {
                    "Name": "tag:eks:nodegroup-name",
                    "Values": [nodegroup.name],
                },
            ],
        )

        result = []
        seen = set()

        for reservation in reservations:
            for instance in reservation["Instances"]:
                instance_id = text(
                    instance.get("InstanceId")
                )

                require(
                    instance_id not in seen,
                    "DUPLICATE_INSTANCE",
                )

                seen.add(instance_id)

                tags = {
                    item["Key"]: item["Value"]
                    for item in instance.get("Tags", [])
                }

                require(
                    tags.get("eks:cluster-name") == CLUSTER
                    and tags.get("eks:nodegroup-name")
                    == nodegroup.name,
                    "INSTANCE_TAG_MISMATCH",
                )

                state = text(
                    instance["State"].get("Name")
                )

                require(
                    state in {
                        "pending", "running",
                        "shutting-down", "terminated",
                        "stopping", "stopped",
                    },
                    "UNKNOWN_INSTANCE_STATE",
                )

                result.append(InstanceObservation(
                    instance_id=instance_id,
                    state=state,
                    availability_zone=text(
                        instance["Placement"].get(
                            "AvailabilityZone"
                        )
                    ),
                ))

        return tuple(sorted(
            result, key=lambda item: item.instance_id
        ))

    def autoscaling_groups(self, nodegroup):
        require(
            type(nodegroup) is NodeGroupObservation,
            "INVALID_NODEGROUP_OBSERVATION",
        )

        require(
            self._autoscaling is not None,
            "ASG_CLIENT_UNAVAILABLE",
        )

        require(
            bool(nodegroup.asg_names),
            "ASG_IDENTITY_UNAVAILABLE",
        )

        groups = paginate(
            self._autoscaling.describe_auto_scaling_groups,
            "AutoScalingGroups",
            "NextToken",
            "NextToken",
            AutoScalingGroupNames=list(
                nodegroup.asg_names
            ),
        )

        names = [
            text(group.get("AutoScalingGroupName"))
            for group in groups
        ]

        require(
            len(names) == len(set(names))
            and set(names) == set(nodegroup.asg_names),
            "ASG_IDENTITY_MISMATCH",
        )

        result = []

        for group in groups:
            minimum = integer(group.get("MinSize"))
            maximum = integer(group.get("MaxSize"))
            desired = integer(group.get("DesiredCapacity"))

            require(
                minimum <= desired <= maximum,
                "INCONSISTENT_ASG_CAPACITY",
            )

            instances = tuple(sorted(
                (
                    text(item.get("InstanceId")),
                    text(item.get("LifecycleState")),
                )
                for item in group["Instances"]
            ))

            require(
                len(instances)
                == len({item[0] for item in instances}),
                "DUPLICATE_ASG_INSTANCE",
            )

            result.append(ASGObservation(
                name=group["AutoScalingGroupName"],
                min_size=minimum,
                max_size=maximum,
                desired_capacity=desired,
                instances=instances,
            ))

        return tuple(sorted(
            result, key=lambda item: item.name
        ))

    def _matches_tags(self, arn):
        response = self._elbv2.describe_tags(
            ResourceArns=[arn]
        )

        descriptions = response["TagDescriptions"]

        require(
            len(descriptions) == 1
            and descriptions[0].get("ResourceArn") == arn,
            "TAG_RESOURCE_MISMATCH",
        )

        items = descriptions[0]["Tags"]

        tags = {
            text(item.get("Key")): item.get("Value")
            for item in items
        }

        require(
            len(tags) == len(items),
            "DUPLICATE_RESOURCE_TAG",
        )

        return all(
            tags.get(key) == value
            for key, value in EXPECTED_TAGS
        )

    def load_balancer(self):
        load_balancers = paginate(
            self._elbv2.describe_load_balancers,
            "LoadBalancers",
            "Marker",
            "NextMarker",
        )

        matched = []

        for lb in load_balancers:
            if lb.get("Type") != "application":
                continue

            arn = text(lb.get("LoadBalancerArn"))

            if self._matches_tags(arn):
                matched.append(lb)

        require(
            len(matched) == 1,
            "ALB_NOT_UNIQUE",
        )

        lb = matched[0]
        arn = lb["LoadBalancerArn"]

        groups = paginate(
            self._elbv2.describe_target_groups,
            "TargetGroups",
            "Marker",
            "NextMarker",
            LoadBalancerArn=arn,
        )

        observations = []
        seen = set()

        for group in groups:
            group_arn = text(group.get("TargetGroupArn"))

            require(
                group_arn not in seen,
                "DUPLICATE_TARGET_GROUP",
            )

            seen.add(group_arn)

            if not self._matches_tags(group_arn):
                continue

            require(
                arn in group.get("LoadBalancerArns", []),
                "TARGET_GROUP_ALB_MISMATCH",
            )

            response = self._elbv2.describe_target_health(
                TargetGroupArn=group_arn
            )

            states = tuple(sorted(
                text(item["TargetHealth"].get("State"))
                for item in response[
                    "TargetHealthDescriptions"
                ]
            ))

            observations.append(TargetGroupObservation(
                arn=group_arn,
                name=text(group.get("TargetGroupName")),
                target_type=text(group.get("TargetType")),
                health_states=states,
            ))

        require(
            bool(observations),
            "TARGET_GROUP_NOT_FOUND",
        )

        return LoadBalancerObservation(
            arn=arn,
            name=text(lb.get("LoadBalancerName")),
            state=text(lb["State"].get("Code")),
            target_groups=tuple(observations),
        )

    def confirm_cluster_identity(self, previous):
        require(
            type(previous) is ClusterIdentity,
            "INVALID_CLUSTER_IDENTITY",
        )

        current = self.cluster()

        require(
            current.arn == previous.arn
            and current.created_at == previous.created_at,
            "CLUSTER_RECREATED",
        )

        return current
