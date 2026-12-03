from datetime import datetime, timezone, timedelta
import json
import socket

import pytest

from test_aws_persistent_fencing_readback_76c1 import (
    arguments,
)

from test_aws_alternative_compute_evidence_76c4 import (
    valid_report,
)

from app.services import (
    aws_persistent_fencing_evidence_provider as provider,
)

from app.services.aws_persistent_fencing_readback import (
    assess_aws_readback,
)

from app.services.aws_alternative_compute_evidence import (
    assess_alternative_compute,
)


@pytest.fixture(autouse=True)
def prohibit_network(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("Network access forbidden")

    monkeypatch.setattr(
        socket.socket, "connect", forbidden
    )
    monkeypatch.setattr(
        socket.socket, "connect_ex", forbidden
    )
    monkeypatch.setattr(
        socket, "create_connection", forbidden
    )
    monkeypatch.setattr(
        socket, "getaddrinfo", forbidden
    )


def integrated_arguments():
    data = arguments()
    plan = data["plan"]
    report = valid_report()

    report.update({
        "cluster_arn": plan.cluster_arn,
        "nodegroup_arn": plan.nodegroup_arn,
        "asg_arn": plan.asg_arn,
        "cluster_tagged_instances": {
            instance_id: "terminated"
            for instance_id in plan.original_instance_ids
        },
    })

    data["alternative_report"] = report

    return data


def assert_hold(result):
    assert result.status == "HOLD"

    for field in (
        "evidence_complete",
        "durable_execution_confirmed",
        "persistent_fence_confirmed",
        "fencing_authorized",
        "promotion_authorized",
        "mutation_authorized",
        "retry_authorized",
        "lock_release_authorized",
    ):
        assert getattr(result, field) is False, field


def assert_required_interlocks(result):
    for reason in (
        "DURABLE_EXECUTION_NOT_VERIFIED",
        "EVIDENCE_AUTHENTICITY_NOT_ESTABLISHED",
        "PERSISTENT_FENCING_INTERLOCK_REQUIRED",
    ):
        assert reason in result.reasons


def assess(data):
    assert (
        provider.assess_aws_readback
        is assess_aws_readback
    )

    assert (
        provider.assess_alternative_compute
        is assess_alternative_compute
    )

    result = (
        provider.assess_integrated_fencing_evidence(
            **data
        )
    )

    assert_hold(result)

    return result


def test_actual_validators_complete_without_authority():
    result = assess(integrated_arguments())

    assert result.aws_conditions_complete is True
    assert result.alternative_observations_complete is True

    assert_required_interlocks(result)
    assert len(result.reasons) == 3


@pytest.mark.parametrize(
    "aws_valid,alternative_valid",
    [
        (True, True),
        (True, False),
        (False, True),
        (False, False),
    ],
)
def test_actual_combined_observations(
    aws_valid, alternative_valid
):
    data = integrated_arguments()

    if not aws_valid:
        data["eks_nodegroup"]["nodegroup"][
            "scalingConfig"
        ]["desiredSize"] = 2

    if not alternative_valid:
        data["alternative_report"][
            "fargate_profiles"
        ] = None

    result = assess(data)

    assert result.aws_conditions_complete is aws_valid

    assert (
        result.alternative_observations_complete
        is alternative_valid
    )

    assert_required_interlocks(result)

    if not aws_valid:
        assert (
            "AWS:EKS_CAPACITY_NOT_CONFIRMED"
            in result.reasons
        )

    if not alternative_valid:
        assert (
            "ALTERNATIVE:FARGATE_ABSENCE_UNCONFIRMED"
            in result.reasons
        )


@pytest.mark.parametrize(
    "case,reason",
    [
        (
            "eks_capacity",
            "EKS_CAPACITY_NOT_CONFIRMED",
        ),
        (
            "asg_capacity",
            "ASG_CAPACITY_NOT_CONFIRMED",
        ),
        (
            "launch_resumed",
            "ASG_LAUNCH_NOT_SUSPENDED",
        ),
        (
            "running_instance",
            "EC2_TERMINATION_NOT_CONFIRMED",
        ),
        (
            "missing_instance",
            "EC2_INVENTORY_MISMATCH",
        ),
        (
            "warm_pool",
            "WARM_POOL_NOT_EMPTY_OR_UNKNOWN",
        ),
        (
            "wrong_asg",
            "ASG_IDENTITY_MISMATCH",
        ),
        (
            "incomplete_pagination",
            "EC2_INCOMPLETE_PAGINATION",
        ),
        (
            "failed_update",
            "EKS_UPDATE_NOT_SUCCESSFUL",
        ),
        (
            "wrong_update",
            "EKS_UPDATE_ID_MISMATCH",
        ),
        (
            "stale",
            "STALE_OR_FUTURE_READBACK",
        ),
    ],
)
def test_actual_aws_rejection(case, reason):
    data = integrated_arguments()

    group = data["asg_response"][
        "AutoScalingGroups"
    ][0]

    instances = data["ec2_response"][
        "Reservations"
    ][0]["Instances"]

    if case == "eks_capacity":
        data["eks_nodegroup"]["nodegroup"][
            "scalingConfig"
        ]["desiredSize"] = 1

    elif case == "asg_capacity":
        group["DesiredCapacity"] = 1

    elif case == "launch_resumed":
        group["SuspendedProcesses"] = []

    elif case == "running_instance":
        instances[0]["State"]["Name"] = "running"

    elif case == "missing_instance":
        instances.pop()

    elif case == "warm_pool":
        data["warm_pool_response"]["Instances"] = [
            {"InstanceId": "synthetic-warm-instance"}
        ]

    elif case == "wrong_asg":
        group["AutoScalingGroupARN"] = "wrong"

    elif case == "incomplete_pagination":
        data["ec2_response"]["NextToken"] = "more"

    elif case == "failed_update":
        data["eks_update"]["update"]["status"] = "Failed"

    elif case == "wrong_update":
        data["eks_update"]["update"]["id"] = "wrong"

    elif case == "stale":
        data["observed_at"] = (
            datetime.now(timezone.utc)
            - timedelta(seconds=60)
        )

    result = assess(data)

    assert result.aws_conditions_complete is False
    assert result.alternative_observations_complete is True
    assert "AWS:" + reason in result.reasons

    assert_required_interlocks(result)


@pytest.mark.parametrize(
    "field,value,reason",
    [
        (
            "fargate_profiles",
            None,
            "FARGATE_ABSENCE_UNCONFIRMED",
        ),
        (
            "warm_pool_count",
            None,
            "WARM_POOL_COUNT_NOT_CONFIRMED_ZERO",
        ),
        (
            "scheduled_action_count",
            1,
            "SCHEDULED_ACTION_COUNT_NOT_CONFIRMED_ZERO",
        ),
        (
            "scaling_policy_count",
            1,
            "SCALING_POLICY_COUNT_NOT_CONFIRMED_ZERO",
        ),
        (
            "eks_auto_mode_enabled",
            True,
            "EKS_AUTO_MODE_NOT_CONFIRMED_DISABLED",
        ),
        (
            "cluster_arn",
            "wrong",
            "CLUSTER_ARN_MISMATCH",
        ),
        (
            "asg_arn",
            "wrong",
            "ASG_ARN_MISMATCH",
        ),
        (
            "cluster_tagged_instances",
            {"synthetic-instance": "running"},
            "NONTERMINATED_TAGGED_INSTANCE_PRESENT",
        ),
        (
            "nodegroups",
            ["unexpected-nodegroup"],
            "UNEXPECTED_NODEGROUP_INVENTORY",
        ),
    ],
)
def test_actual_alternative_rejection(
    field, value, reason
):
    data = integrated_arguments()

    data["alternative_report"][field] = value

    result = assess(data)

    assert result.aws_conditions_complete is True
    assert result.alternative_observations_complete is False

    assert "ALTERNATIVE:" + reason in result.reasons

    assert_required_interlocks(result)


@pytest.mark.parametrize(
    "label",
    [
        "EKS Fargate inventory",
        "ASG Warm Pool",
        "ASG scheduled actions",
        "ASG scaling policies",
    ],
)
def test_actual_access_denied(label):
    data = integrated_arguments()

    record = data["alternative_report"][
        "requests"
    ][label]

    record.update({
        "status": "FAILED",
        "http_status": 403,
        "pagination_complete": False,
        "request_id": None,
    })

    result = assess(data)

    assert result.alternative_observations_complete is False

    assert (
        "ALTERNATIVE:" + label + ": QUERY_UNCONFIRMED"
        in result.reasons
    )


def test_actual_alternative_stale_report():
    data = integrated_arguments()

    data["alternative_report"]["collected_at"] = (
        datetime.now(timezone.utc)
        - timedelta(seconds=60)
    ).isoformat()

    result = assess(data)

    assert result.alternative_observations_complete is False

    assert (
        "ALTERNATIVE:STALE_OR_INVALID_REPORT"
        in result.reasons
    )


def test_self_declared_authority_cannot_bypass_hold():
    data = integrated_arguments()

    for field in (
        "karpenter_block_confirmed",
        "alternative_compute_block_confirmed",
        "persistent_fencing_confirmed",
        "promotion_authorized",
        "durable_execution_confirmed",
        "evidence_complete",
    ):
        data["alternative_report"][field] = True

    result = assess(data)

    assert result.aws_conditions_complete is True
    assert result.alternative_observations_complete is True

    assert_required_interlocks(result)


def test_saved_live_report_cannot_authorize_recovery(tmp_path):
    data = integrated_arguments()

    # Synthetic incomplete observations, not operational evidence.
    report = data["alternative_report"]

    for field in (
        "fargate_profiles",
        "warm_pool_count",
        "scheduled_action_count",
        "scaling_policy_count",
    ):
        report[field] = None

    path = tmp_path / "synthetic-readonly-evidence.json"

    path.write_text(
        json.dumps(report),
        encoding="utf-8",
    )

    data["alternative_report"] = json.loads(
        path.read_text(encoding="utf-8")
    )

    result = assess(data)

    assert result.alternative_observations_complete is False

    assert any(
        reason.startswith("ALTERNATIVE:")
        for reason in result.reasons
    )

    assert_required_interlocks(result)


def test_invalid_plan_cannot_authorize_recovery():
    data = integrated_arguments()
    data["plan"] = None

    result = assess(data)

    assert result.aws_conditions_complete is False
    assert result.alternative_observations_complete is False
    assert result.reasons == ("INVALID_PLAN",)
