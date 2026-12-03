from dataclasses import replace
from datetime import datetime, timezone, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.services.aws_resource_discovery import (
    ClusterIdentity,
    NodeGroupObservation,
    InstanceObservation,
    ASGObservation,
)

from app.services.aws_fencing_plan import AWSFencingPlan

from app.services.aws_fencing_readback import (
    collect_aws_fencing_readback,
)


@pytest.fixture
def context(tmp_path):

    now = datetime.now(timezone.utc)
    prefix = "arn:aws:eks:ap-northeast-2:123456789012"

    cluster = ClusterIdentity(
        name="example-eks-cluster",
        arn=prefix + ":cluster/example-eks-cluster",
        created_at=now-timedelta(days=1),
        status="ACTIVE",
    )

    group = NodeGroupObservation(
        name="synthetic",
        arn=prefix + ":nodegroup/example-eks-cluster/synthetic/test",
        status="ACTIVE",
        min_size=0,
        max_size=2,
        desired_size=0,
        asg_names=("synthetic-asg",),
    )

    instance = InstanceObservation(
        instance_id="synthetic-instance",
        state="terminated",
        availability_zone="ap-northeast-2a",
    )

    asg = ASGObservation(
        name="synthetic-asg",
        min_size=0,
        max_size=2,
        desired_capacity=0,
        instances=(),
    )

    plan = AWSFencingPlan(
        operation_id=str(uuid4()),
        cluster_arn=cluster.arn,
        cluster_created_at=cluster.created_at,
        nodegroup_arn=group.arn,
        nodegroup_name=group.name,
        original_max_size=2,
        original_instance_ids=(instance.instance_id,),
        asg_names=group.asg_names,
        client_request_token="synthetic-token",
        planned_at=now,
    )

    update_id = str(uuid4())

    state = {
        "cluster": cluster,
        "groups": (group,),
        "instances": (instance,),
        "asgs": (asg,),
        "status": "Successful",
        "response_id": update_id,
        "http_status": 200,
        "errors": [],
        "fail": False,
        "context_valid": True,
        "snapshot_count": 0,
        "change_snapshot": False,
    }

    class ReadClients:

        def describe_update(self, **kwargs):

            if state["fail"]:
                raise RuntimeError("Synthetic read failure")

            assert kwargs["update_id"] == update_id

            return {
                "ResponseMetadata": {
                    "HTTPStatusCode": state["http_status"],
                },
                "update": {
                    "id": state["response_id"],
                    "type": "ConfigUpdate",
                    "status": state["status"],
                    "errors": state["errors"],
                },
            }

        def discovery(self):

            state["snapshot_count"] += 1
            current = state["cluster"]

            if (
                state["change_snapshot"]
                and state["snapshot_count"] == 2
            ):
                current = replace(
                    current,
                    created_at=(
                        current.created_at
                        + timedelta(seconds=1)
                    ),
                )

            return SimpleNamespace(
                cluster=lambda: current,
                nodegroups=lambda: state["groups"],
                instances=lambda _: state["instances"],
                autoscaling_groups=lambda _: state["asgs"],
            )

    lock_dir = tmp_path / "lock"
    lock_dir.mkdir(mode=0o700)

    lock = RecoveryProcessLock(lock_dir)

    with lock:

        def collect():
            return collect_aws_fencing_readback(
                plan=plan,
                update_id=update_id,
                read_clients=ReadClients(),
                process_lock=lock,
                context_guard=lambda: state["context_valid"],
            )

        yield state, collect


def assert_no_authority(result):

    assert result.persistent_fence_confirmed is False
    assert result.write_block_confirmed is False
    assert result.promotion_authorized is False
    assert result.lock_release_authorized is False


def test_successful_capacity_readback(context):

    state, collect = context
    result = collect()

    assert result.update_successful is True
    assert result.capacity_zero_observed is True
    assert result.original_instances_terminated is True
    assert result.asg_empty_observed is True
    assert state["snapshot_count"] == 2

    assert_no_authority(result)


@pytest.mark.parametrize(
    "status",
    ["InProgress", "Failed", "Cancelled", "UNKNOWN"],
)
def test_invalid_update_status(context, status):

    state, collect = context
    state["status"] = status

    result = collect()

    assert result.update_successful is False
    assert_no_authority(result)


@pytest.mark.parametrize(
    "case",
    [
        "http",
        "identity",
        "errors",
        "read_failure",
        "additional_group",
        "missing_group",
        "changed_cluster",
        "changed_snapshot",
    ],
)
def test_invalid_readback(context, case):

    state, collect = context

    if case == "http":
        state["http_status"] = 503

    elif case == "identity":
        state["response_id"] = str(uuid4())

    elif case == "errors":
        state["errors"] = [
            {"errorCode": "SyntheticFailure"}
        ]

    elif case == "read_failure":
        state["fail"] = True

    elif case == "additional_group":
        state["groups"] *= 2

    elif case == "missing_group":
        state["groups"] = ()

    elif case == "changed_cluster":
        state["cluster"] = replace(
            state["cluster"],
            created_at=(
                state["cluster"].created_at
                + timedelta(seconds=1)
            ),
        )

    elif case == "changed_snapshot":
        state["change_snapshot"] = True

    result = collect()

    assert result.update_successful is False
    assert_no_authority(result)


def test_invalid_recovery_context(context):

    state, collect = context
    state["context_valid"] = False

    with pytest.raises(
        RuntimeError,
        match="Recovery context changed",
    ):
        collect()


def test_missing_original_instance(context):

    state, collect = context
    state["instances"] = ()

    result = collect()

    assert result.original_instances_terminated is False
    assert_no_authority(result)
