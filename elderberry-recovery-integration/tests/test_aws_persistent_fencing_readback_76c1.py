from datetime import datetime, timezone, timedelta

import pytest

from test_aws_persistent_fencing_plan_76b1 import build

from app.services.aws_persistent_fencing_readback import (
    assess_aws_readback,
)


UPDATE_ID = "00000000-0000-4000-8000-000000000001"


def response(**values):
    return {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
        **values,
    }


def arguments():
    plan = build()

    return {
        "plan": plan,
        "observed_at": datetime.now(timezone.utc),
        "expected_update_id": UPDATE_ID,

        "eks_update": response(
            update={
                "id": UPDATE_ID,
                "type": "ConfigUpdate",
                "status": "Successful",
                "errors": [],
            },
        ),

        "eks_nodegroup": response(
            nodegroup={
                "nodegroupArn": plan.nodegroup_arn,
                "clusterName": (
                    plan.scale_parameters["clusterName"]
                ),
                "nodegroupName": (
                    plan.scale_parameters["nodegroupName"]
                ),
                "status": "ACTIVE",
                "scalingConfig": {
                    "minSize": 0,
                    "maxSize": 2,
                    "desiredSize": 0,
                },
                "resources": {
                    "autoScalingGroups": [
                        {"name": plan.asg_name},
                    ],
                },
            },
        ),

        "asg_response": response(
            AutoScalingGroups=[{
                "AutoScalingGroupARN": plan.asg_arn,
                "AutoScalingGroupName": plan.asg_name,
                "MinSize": 0,
                "MaxSize": 2,
                "DesiredCapacity": 0,
                "Instances": [],
                "SuspendedProcesses": [
                    {"ProcessName": "Launch"},
                ],
            }],
        ),

        "ec2_response": response(
            Reservations=[{
                "Instances": [
                    {
                        "InstanceId": instance_id,
                        "State": {
                            "Name": "terminated",
                        },
                    }
                    for instance_id
                    in plan.original_instance_ids
                ],
            }],
        ),

        "warm_pool_response": response(
            Instances=[],
        ),
    }


def assert_no_authority(result):
    assert result.fencing_authorized is False
    assert result.promotion_authorized is False
    assert result.mutation_authorized is False
    assert result.lock_release_authorized is False


def blocked(data, reason):
    result = assess_aws_readback(**data)

    assert result.aws_conditions_complete is False
    assert reason in result.reasons

    assert_no_authority(result)


def test_complete_readback():
    result = assess_aws_readback(**arguments())

    assert result.aws_conditions_complete is True
    assert result.reasons == ()

    assert_no_authority(result)


@pytest.mark.parametrize(
    "field",
    [
        "eks_update",
        "eks_nodegroup",
        "asg_response",
        "ec2_response",
        "warm_pool_response",
    ],
)
def test_invalid_http_response(field):
    data = arguments()

    data[field]["ResponseMetadata"][
        "HTTPStatusCode"
    ] = 403

    result = assess_aws_readback(**data)

    assert result.aws_conditions_complete is False
    assert_no_authority(result)


@pytest.mark.parametrize(
    "field",
    [
        "eks_update",
        "eks_nodegroup",
        "asg_response",
        "ec2_response",
        "warm_pool_response",
    ],
)
def test_incomplete_pagination(field):
    data = arguments()
    data[field]["NextToken"] = "more"

    result = assess_aws_readback(**data)

    assert result.aws_conditions_complete is False
    assert_no_authority(result)


@pytest.mark.parametrize(
    "status",
    ["InProgress", "Failed", "Cancelled", None],
)
def test_update_not_successful(status):
    data = arguments()
    data["eks_update"]["update"]["status"] = status

    blocked(data, "EKS_UPDATE_NOT_SUCCESSFUL")


def test_wrong_update_id():
    data = arguments()
    data["eks_update"]["update"]["id"] = "wrong"

    blocked(data, "EKS_UPDATE_ID_MISMATCH")


def test_update_errors():
    data = arguments()
    data["eks_update"]["update"]["errors"] = [
        {"errorCode": "test"},
    ]

    blocked(data, "EKS_UPDATE_ERRORS")


@pytest.mark.parametrize(
    "value",
    [1, 2, None, False, "0"],
)
def test_eks_nonzero_or_invalid_capacity(value):
    data = arguments()

    data["eks_nodegroup"]["nodegroup"][
        "scalingConfig"
    ]["desiredSize"] = value

    blocked(data, "EKS_CAPACITY_NOT_CONFIRMED")


@pytest.mark.parametrize(
    "value",
    [1, 2, None, False, "0"],
)
def test_asg_nonzero_or_invalid_capacity(value):
    data = arguments()

    data["asg_response"]["AutoScalingGroups"][0][
        "DesiredCapacity"
    ] = value

    blocked(data, "ASG_CAPACITY_NOT_CONFIRMED")


def test_wrong_nodegroup():
    data = arguments()

    data["eks_nodegroup"]["nodegroup"][
        "nodegroupArn"
    ] = "wrong"

    blocked(data, "NODEGROUP_IDENTITY_MISMATCH")


def test_wrong_asg():
    data = arguments()

    data["asg_response"]["AutoScalingGroups"][0][
        "AutoScalingGroupARN"
    ] = "wrong"

    blocked(data, "ASG_IDENTITY_MISMATCH")


def test_nodegroup_asg_binding_changed():
    data = arguments()

    data["eks_nodegroup"]["nodegroup"][
        "resources"
    ]["autoScalingGroups"].append(
        {"name": "replacement-asg"}
    )

    blocked(data, "NODEGROUP_ASG_BINDING_MISMATCH")


def test_launch_resumed():
    data = arguments()

    data["asg_response"]["AutoScalingGroups"][0][
        "SuspendedProcesses"
    ] = []

    blocked(data, "ASG_LAUNCH_NOT_SUSPENDED")


def test_terminate_suspended():
    data = arguments()

    data["asg_response"]["AutoScalingGroups"][0][
        "SuspendedProcesses"
    ].append({"ProcessName": "Terminate"})

    blocked(data, "ASG_TERMINATE_SUSPENDED")


def test_replacement_instance():
    data = arguments()

    data["asg_response"]["AutoScalingGroups"][0][
        "Instances"
    ] = [{"InstanceId": "replacement"}]

    blocked(data, "ASG_INSTANCES_REMAIN")


@pytest.mark.parametrize(
    "state",
    [
        "running",
        "pending",
        "stopping",
        "stopped",
        "shutting-down",
    ],
)
def test_original_instance_not_terminated(state):
    data = arguments()

    data["ec2_response"]["Reservations"][0][
        "Instances"
    ][0]["State"]["Name"] = state

    blocked(data, "EC2_TERMINATION_NOT_CONFIRMED")


def test_original_instance_missing():
    data = arguments()

    data["ec2_response"]["Reservations"][0][
        "Instances"
    ].pop()

    blocked(data, "EC2_INVENTORY_MISMATCH")


def test_empty_ec2_response():
    data = arguments()

    data["ec2_response"]["Reservations"] = []

    blocked(data, "EC2_INVENTORY_MISMATCH")


def test_unknown_ec2_instance():
    data = arguments()

    data["ec2_response"]["Reservations"][0][
        "Instances"
    ].append({
        "InstanceId": "unknown",
        "State": {"Name": "terminated"},
    })

    blocked(data, "EC2_INVENTORY_MISMATCH")


def test_duplicate_ec2_instance():
    data = arguments()

    instances = data["ec2_response"][
        "Reservations"
    ][0]["Instances"]

    instances.append(instances[0])

    blocked(data, "DUPLICATE_EC2_INSTANCE")


@pytest.mark.parametrize(
    "value",
    [
        None,
        {},
        [{"InstanceId": "warm-instance"}],
    ],
)
def test_warm_pool_not_empty_or_unknown(value):
    data = arguments()

    data["warm_pool_response"]["Instances"] = value

    blocked(data, "WARM_POOL_NOT_EMPTY_OR_UNKNOWN")


def test_missing_warm_pool_inventory():
    data = arguments()

    del data["warm_pool_response"]["Instances"]

    blocked(data, "WARM_POOL_NOT_EMPTY_OR_UNKNOWN")


@pytest.mark.parametrize(
    "seconds",
    [-31, 1, -3600],
)
def test_invalid_observation_age(seconds):
    data = arguments()

    data["observed_at"] = (
        datetime.now(timezone.utc)
        + timedelta(seconds=seconds)
    )

    blocked(data, "STALE_OR_FUTURE_READBACK")


def test_naive_observation():
    data = arguments()
    data["observed_at"] = datetime.now()

    blocked(data, "INVALID_OBSERVATION_TIME")


def test_invalid_plan():
    data = arguments()
    data["plan"] = None

    blocked(data, "INVALID_PLAN")
