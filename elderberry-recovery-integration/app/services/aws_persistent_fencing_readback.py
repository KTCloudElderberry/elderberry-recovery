"""AWS fencing response validation.

Response parsing only. No live transport, authenticated
evidence, mutation authority or promotion authority.
"""

from dataclasses import dataclass
from datetime import datetime, timezone

from app.services.aws_persistent_fencing_plan import (
    PersistentFencingPlan,
)


@dataclass(frozen=True)
class FencingReadbackResult:
    aws_conditions_complete: bool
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


def valid_response(response):
    if type(response) is not dict:
        return False

    metadata = response.get("ResponseMetadata")

    return (
        type(metadata) is dict
        and type(metadata.get("HTTPStatusCode")) is int
        and metadata["HTTPStatusCode"] == 200
    )


def zero(value):
    return type(value) is int and value == 0


def assess_aws_readback(
    *,
    plan,
    observed_at,
    expected_update_id,
    eks_update,
    eks_nodegroup,
    asg_response,
    ec2_response,
    warm_pool_response,
):
    reasons = []

    def check(condition, reason):
        if not condition:
            reasons.append(reason)

    if type(plan) is not PersistentFencingPlan:
        return FencingReadbackResult(
            False,
            ("INVALID_PLAN",),
        )

    if (
        type(observed_at) is not datetime
        or observed_at.utcoffset() is None
    ):
        reasons.append("INVALID_OBSERVATION_TIME")
    else:
        age = (
            datetime.now(timezone.utc) - observed_at
        ).total_seconds()

        check(
            0 <= age <= 30,
            "STALE_OR_FUTURE_READBACK",
        )

    responses = {
        "EKS_UPDATE": eks_update,
        "EKS_NODEGROUP": eks_nodegroup,
        "ASG": asg_response,
        "EC2": ec2_response,
        "WARM_POOL": warm_pool_response,
    }

    for name, response in responses.items():
        check(
            valid_response(response),
            name + "_INVALID_RESPONSE",
        )

        if type(response) is dict:
            check(
                response.get("NextToken") in (None, ""),
                name + "_INCOMPLETE_PAGINATION",
            )

    if reasons:
        return FencingReadbackResult(
            False,
            tuple(reasons),
        )

    # EKS update receipt.
    update = eks_update.get("update")

    if type(update) is not dict:
        reasons.append("INVALID_EKS_UPDATE")
    else:
        from uuid import UUID

        try:
            valid_id = (
                type(expected_update_id) is str
                and str(UUID(expected_update_id))
                    == expected_update_id
                and UUID(expected_update_id).int != 0
            )
        except (ValueError, TypeError):
            valid_id = False

        check(
            valid_id
            and update.get("id") == expected_update_id,
            "EKS_UPDATE_ID_MISMATCH",
        )

        check(
            update.get("type") == "ConfigUpdate",
            "EKS_UPDATE_TYPE_MISMATCH",
        )

        check(
            update.get("status") == "Successful",
            "EKS_UPDATE_NOT_SUCCESSFUL",
        )

        check(
            type(update.get("errors")) is list
            and update["errors"] == [],
            "EKS_UPDATE_ERRORS",
        )

    # EKS nodegroup state.
    nodegroup = eks_nodegroup.get("nodegroup")

    if type(nodegroup) is not dict:
        reasons.append("INVALID_NODEGROUP")
    else:
        check(
            nodegroup.get("nodegroupArn")
                == plan.nodegroup_arn
            and nodegroup.get("clusterName")
                == plan.scale_parameters["clusterName"]
            and nodegroup.get("nodegroupName")
                == plan.scale_parameters["nodegroupName"],
            "NODEGROUP_IDENTITY_MISMATCH",
        )

        check(
            nodegroup.get("status") == "ACTIVE",
            "NODEGROUP_NOT_ACTIVE",
        )

        scaling = nodegroup.get("scalingConfig")

        check(
            type(scaling) is dict
            and zero(scaling.get("minSize"))
            and zero(scaling.get("desiredSize"))
            and type(scaling.get("maxSize")) is int
            and scaling["maxSize"]
                == plan.original_max_size,
            "EKS_CAPACITY_NOT_CONFIRMED",
        )

        resources = nodegroup.get("resources")

        groups = (
            resources.get("autoScalingGroups")
            if type(resources) is dict
            else None
        )

        check(
            type(groups) is list
            and groups == [{"name": plan.asg_name}],
            "NODEGROUP_ASG_BINDING_MISMATCH",
        )

    # ASG capacity and suspended processes.
    groups = asg_response.get("AutoScalingGroups")

    if (
        type(groups) is not list
        or len(groups) != 1
        or type(groups[0]) is not dict
    ):
        reasons.append("INVALID_ASG_INVENTORY")
    else:
        group = groups[0]

        check(
            group.get("AutoScalingGroupARN")
                == plan.asg_arn
            and group.get("AutoScalingGroupName")
                == plan.asg_name,
            "ASG_IDENTITY_MISMATCH",
        )

        check(
            zero(group.get("MinSize"))
            and zero(group.get("DesiredCapacity"))
            and type(group.get("MaxSize")) is int
            and group["MaxSize"]
                == plan.original_max_size,
            "ASG_CAPACITY_NOT_CONFIRMED",
        )

        check(
            type(group.get("Instances")) is list
            and group["Instances"] == [],
            "ASG_INSTANCES_REMAIN",
        )

        processes = group.get("SuspendedProcesses")

        if (
            type(processes) is not list
            or not all(
                type(item) is dict
                and type(item.get("ProcessName")) is str
                for item in processes
            )
        ):
            reasons.append(
                "INVALID_SUSPENDED_PROCESSES"
            )
        else:
            names = [
                item["ProcessName"]
                for item in processes
            ]

            check(
                names.count("Launch") == 1,
                "ASG_LAUNCH_NOT_SUSPENDED",
            )

            check(
                "Terminate" not in names,
                "ASG_TERMINATE_SUSPENDED",
            )

    # EC2 termination evidence.
    reservations = ec2_response.get("Reservations")
    observed_instances = {}

    if type(reservations) is not list:
        reasons.append("INVALID_EC2_RESERVATIONS")
    else:
        for reservation in reservations:
            if (
                type(reservation) is not dict
                or type(
                    reservation.get("Instances")
                ) is not list
            ):
                reasons.append(
                    "INVALID_EC2_RESERVATION"
                )
                continue

            for instance in reservation["Instances"]:
                if type(instance) is not dict:
                    reasons.append(
                        "INVALID_EC2_INSTANCE"
                    )
                    continue

                instance_id = instance.get("InstanceId")
                state = instance.get("State")

                if (
                    type(instance_id) is not str
                    or type(state) is not dict
                    or type(state.get("Name")) is not str
                ):
                    reasons.append(
                        "INVALID_EC2_INSTANCE_STATE"
                    )
                    continue

                if instance_id in observed_instances:
                    reasons.append(
                        "DUPLICATE_EC2_INSTANCE"
                    )
                    continue

                observed_instances[instance_id] = (
                    state["Name"]
                )

    check(
        set(observed_instances)
            == set(plan.original_instance_ids),
        "EC2_INVENTORY_MISMATCH",
    )

    check(
        bool(observed_instances)
        and all(
            state == "terminated"
            for state in observed_instances.values()
        ),
        "EC2_TERMINATION_NOT_CONFIRMED",
    )

    # Empty warm pool evidence.
    instances = warm_pool_response.get("Instances")

    check(
        type(instances) is list
        and instances == [],
        "WARM_POOL_NOT_EMPTY_OR_UNKNOWN",
    )

    return FencingReadbackResult(
        aws_conditions_complete=not reasons,
        reasons=tuple(reasons),
    )
