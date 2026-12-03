from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

import app.services.aws_integrated_evidence_collector as module

from app.services.aws_persistent_fencing_plan import (
    PersistentFencingPlan, CLUSTER, NODEGROUP,
)


@pytest.fixture
def setup(monkeypatch):
    plan = PersistentFencingPlan(
        operation_id=str(uuid4()),
        cluster_arn="synthetic-cluster",
        nodegroup_arn="synthetic-nodegroup",
        asg_arn="synthetic-asg",
        asg_name="synthetic-group",
        original_max_size=2,
        original_instance_ids=("i-00000001", "i-00000002"),
        planned_at=datetime.now(timezone.utc),
    )

    update_id = str(uuid4())
    lock = Mock(spec_set=["assert_owned"])
    guard = Mock(return_value=True)
    calls = []

    def response(**data):
        calls.append(True)
        return {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
                "RequestId": str(uuid4()),
            },
            **data,
        }

    eks = SimpleNamespace(
        describe_update=lambda **kw: response(
            update={
                "id": update_id,
                "type": "ConfigUpdate",
                "status": "Successful",
                "errors": [],
            }
        ),
        describe_nodegroup=lambda **kw: response(
            nodegroup={
                "nodegroupArn": plan.nodegroup_arn,
                "clusterName": CLUSTER,
                "nodegroupName": NODEGROUP,
                "status": "ACTIVE",
                "scalingConfig": {
                    "minSize": 0,
                    "desiredSize": 0,
                    "maxSize": 2,
                },
                "resources": {
                    "autoScalingGroups": [
                        {"name": plan.asg_name}
                    ]
                },
            }
        ),
        describe_cluster=lambda **kw: response(
            cluster={
                "arn": plan.cluster_arn,
                "computeConfig": {"enabled": False},
            }
        ),
        list_nodegroups=lambda **kw: response(
            nodegroups=[NODEGROUP]
        ),
        list_fargate_profiles=lambda **kw: response(
            fargateProfileNames=[]
        ),
    )

    autoscaling = SimpleNamespace(
        describe_auto_scaling_groups=lambda **kw: response(
            AutoScalingGroups=[{
                "AutoScalingGroupARN": plan.asg_arn,
                "AutoScalingGroupName": plan.asg_name,
                "MinSize": 0,
                "DesiredCapacity": 0,
                "MaxSize": 2,
                "Instances": [],
                "SuspendedProcesses": [
                    {"ProcessName": "Launch"}
                ],
            }]
        ),
        describe_warm_pool=lambda **kw: response(
            Instances=[]
        ),
        describe_scheduled_actions=lambda **kw: response(
            ScheduledUpdateGroupActions=[]
        ),
        describe_policies=lambda **kw: response(
            ScalingPolicies=[]
        ),
    )

    ec2 = SimpleNamespace(
        describe_instances=lambda **kw: response(
            Reservations=[{
                "Instances": [
                    {
                        "InstanceId": identity,
                        "State": {"Name": "terminated"},
                    }
                    for identity in plan.original_instance_ids
                ]
            }]
        )
    )

    clients = {
        "eks": eks,
        "autoscaling": autoscaling,
        "ec2": ec2,
    }

    @contextmanager
    def factory(**kwargs):
        yield SimpleNamespace(_get=clients.__getitem__)

    monkeypatch.setattr(
        module, "create_aws_read_clients", factory
    )

    arguments = {
        "session": object(),
        "plan": plan,
        "expected_update_id": update_id,
        "process_lock": lock,
        "context_guard": guard,
    }

    return arguments, clients, calls


def test_complete_observation_remains_hold(setup):
    arguments, _, calls = setup

    result = module.collect_integrated_evidence(**arguments)

    assert len(calls) == 11
    assert result["assessment"].aws_conditions_complete is True
    assert result["assessment"].alternative_observations_complete is True
    assert result["status"] == "HOLD"
    assert result["execution_authorized"] is False
    assert result["promotion_authorized"] is False
    assert result["persistent_fencing_verified"] is False


def test_context_failure_prevents_requests(setup):
    arguments, _, calls = setup
    arguments["context_guard"].return_value = False

    with pytest.raises(RuntimeError):
        module.collect_integrated_evidence(**arguments)

    assert calls == []


def test_unknown_inventory_is_not_empty(setup):
    arguments, clients, _ = setup

    clients["autoscaling"].describe_warm_pool = Mock(
        return_value={
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
                "RequestId": "synthetic",
            }
        }
    )

    with pytest.raises(RuntimeError, match="AWS_INVENTORY_INVALID"):
        module.collect_integrated_evidence(**arguments)


def test_active_fargate_remains_hold(setup):
    arguments, clients, _ = setup

    clients["eks"].list_fargate_profiles = Mock(
        return_value={
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
                "RequestId": "synthetic",
            },
            "fargateProfileNames": ["active-profile"],
        }
    )

    result = module.collect_integrated_evidence(**arguments)

    assert result["assessment"].alternative_observations_complete is False
    assert result["execution_authorized"] is False


def test_invalid_update_id_prevents_requests(setup):
    arguments, _, calls = setup
    arguments["expected_update_id"] = "invalid"

    with pytest.raises(ValueError):
        module.collect_integrated_evidence(**arguments)

    assert calls == []
