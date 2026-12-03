from datetime import datetime, timezone, timedelta
from uuid import uuid4

import pytest

from botocore.session import get_session
from botocore.validate import validate_parameters

from app.services.aws_persistent_fencing_plan import (
    CLUSTER,
    NODEGROUP,
    PersistentFencingPlanError,
    build_persistent_fencing_plan,
)


ACCOUNT = "123456789012"
ASG = "isolated-test-asg"


def arguments():
    return {
        "operation_id": str(uuid4()),
        "cluster_arn": (
            f"arn:aws:eks:ap-northeast-2:{ACCOUNT}"
            f":cluster/{CLUSTER}"
        ),
        "nodegroup_arn": (
            f"arn:aws:eks:ap-northeast-2:{ACCOUNT}"
            f":nodegroup/{CLUSTER}/{NODEGROUP}/test-id"
        ),
        "asg_arn": (
            f"arn:aws:autoscaling:ap-northeast-2:{ACCOUNT}"
            f":autoScalingGroup:test-id:"
            f"autoScalingGroupName/{ASG}"
        ),
        "asg_name": ASG,
        "original_max_size": 2,
        "original_instance_ids": (
            "i-00000000000000001",
            "i-00000000000000002",
        ),
        "observed_at": datetime.now(timezone.utc),
    }


def build(**changes):
    data = arguments()
    data.update(changes)

    return build_persistent_fencing_plan(**data)


def test_suspend_parameters():
    plan = build()

    assert plan.suspend_parameters == {
        "AutoScalingGroupName": ASG,
        "ScalingProcesses": ["Launch"],
    }


def test_scale_parameters():
    plan = build()

    assert plan.scale_parameters == {
        "clusterName": CLUSTER,
        "nodegroupName": NODEGROUP,
        "scalingConfig": {
            "minSize": 0,
            "maxSize": 2,
            "desiredSize": 0,
        },
        "clientRequestToken": plan.operation_id,
    }


def test_execution_order():
    plan = build()
    order = plan.execution_order

    assert order.index(
        "VERIFY_PRECONDITIONS"
    ) < order.index("SUSPEND_ASG_LAUNCH")

    assert order.index(
        "VERIFY_ASG_LAUNCH_SUSPENDED"
    ) < order.index("SCALE_EKS_TO_ZERO")

    assert order[-1] == "VERIFY_PERSISTENT_FENCING"


def test_no_authority():
    plan = build()

    assert plan.mutation_authorized is False
    assert plan.promotion_authorized is False
    assert plan.lock_release_authorized is False


def test_parameter_copy():
    plan = build()

    suspend = plan.suspend_parameters
    suspend["ScalingProcesses"].append("Terminate")

    scale = plan.scale_parameters
    scale["scalingConfig"]["desiredSize"] = 2

    assert plan.suspend_parameters[
        "ScalingProcesses"
    ] == ["Launch"]

    assert plan.scale_parameters[
        "scalingConfig"
    ]["desiredSize"] == 0


@pytest.mark.parametrize(
    "value",
    [None, True, "", "invalid", 
     "00000000-0000-0000-0000-000000000000"],
)
def test_invalid_operation(value):
    with pytest.raises(PersistentFencingPlanError):
        build(operation_id=value)


@pytest.mark.parametrize(
    "value",
    [None, True, "", "invalid", 0],
)
def test_invalid_asg_name(value):
    with pytest.raises(PersistentFencingPlanError):
        build(asg_name=value)


@pytest.mark.parametrize(
    "value",
    [0, 1, 3, -1, True, None, "2"],
)
def test_unexpected_capacity(value):
    with pytest.raises(PersistentFencingPlanError):
        build(original_max_size=value)


@pytest.mark.parametrize(
    "value",
    [
        (),
        ("i-00000000000000001",),
        (
            "i-00000000000000001",
            "i-00000000000000001",
        ),
        ("invalid", "i-00000000000000002"),
        (True, "i-00000000000000002"),
        [
            "i-00000000000000001",
            "i-00000000000000002",
        ],
    ],
)
def test_invalid_inventory(value):
    with pytest.raises(PersistentFencingPlanError):
        build(original_instance_ids=value)


@pytest.mark.parametrize(
    "field",
    ["cluster_arn", "nodegroup_arn", "asg_arn"],
)
def test_invalid_arn(field):
    with pytest.raises(PersistentFencingPlanError):
        build(**{field: "invalid"})


@pytest.mark.parametrize(
    "field",
    ["cluster_arn", "nodegroup_arn", "asg_arn"],
)
def test_account_mismatch(field):
    value = arguments()[field].replace(
        ACCOUNT, "999999999999"
    )

    with pytest.raises(PersistentFencingPlanError):
        build(**{field: value})


def test_cluster_mismatch():
    value = arguments()["cluster_arn"].replace(
        CLUSTER, "different-cluster"
    )

    with pytest.raises(PersistentFencingPlanError):
        build(cluster_arn=value)


def test_nodegroup_mismatch():
    value = arguments()["nodegroup_arn"].replace(
        NODEGROUP, "different-nodegroup"
    )

    with pytest.raises(PersistentFencingPlanError):
        build(nodegroup_arn=value)


def test_asg_mismatch():
    with pytest.raises(PersistentFencingPlanError):
        build(asg_name="different-asg")


@pytest.mark.parametrize(
    "seconds",
    [-31, 1, -3600],
)
def test_invalid_observation_age(seconds):
    with pytest.raises(PersistentFencingPlanError):
        build(
            observed_at=datetime.now(timezone.utc)
            + timedelta(seconds=seconds)
        )


def test_naive_observation():
    with pytest.raises(PersistentFencingPlanError):
        build(observed_at=datetime.now())


def test_missing_observation():
    with pytest.raises(PersistentFencingPlanError):
        build(observed_at=None)


def test_local_sdk_suspend_contract():
    plan = build()

    operation = (
        get_session()
        .get_service_model("autoscaling")
        .operation_model("SuspendProcesses")
    )

    validate_parameters(
        plan.suspend_parameters,
        operation.input_shape,
    )


def test_local_sdk_scale_contract():
    plan = build()

    operation = (
        get_session()
        .get_service_model("eks")
        .operation_model("UpdateNodegroupConfig")
    )

    validate_parameters(
        plan.scale_parameters,
        operation.input_shape,
    )
