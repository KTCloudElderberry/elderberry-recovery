from datetime import datetime, timedelta, timezone

import pytest

from app.services.aws_alternative_compute_evidence import (
    REQUIRED_REQUESTS,
    assess_alternative_compute,
)


CLUSTER = (
    "arn:aws:eks:ap-northeast-2:"
    "123456789012:cluster/example-eks-cluster"
)

NODEGROUP = (
    "example-eks-nodegroup"
)

NODEGROUP_ARN = (
    "arn:aws:eks:ap-northeast-2:"
    "123456789012:nodegroup/example-eks-cluster/"
    + NODEGROUP + "/test"
)

ASG = (
    "arn:aws:autoscaling:ap-northeast-2:"
    "123456789012:autoScalingGroup:test:"
    "autoScalingGroupName/test"
)


def valid_report():
    now = datetime.now(timezone.utc).isoformat()

    return {
        "collected_at": now,
        "cluster": "example-eks-cluster",
        "cluster_arn": CLUSTER,
        "nodegroup": NODEGROUP,
        "nodegroup_arn": NODEGROUP_ARN,
        "asg_arn": ASG,
        "nodegroups": [NODEGROUP],
        "eks_auto_mode_enabled": False,
        "fargate_profiles": [],
        "warm_pool_count": 0,
        "scheduled_action_count": 0,
        "scaling_policy_count": 0,
        "cluster_tagged_instances": {},
        "requests": {
            label: {
                "service": service,
                "operation": operation,
                "status": "SUCCESS",
                "http_status": 200,
                "pagination_complete": True,
                "request_id": "synthetic-test-request",
                "started_at": now,
                "finished_at": now,
            }
            for label, (
                service, operation
            ) in REQUIRED_REQUESTS.items()
        },
    }


def assess(report, **kwargs):
    return assess_alternative_compute(
        report=report,
        expected_cluster_arn=CLUSTER,
        expected_nodegroup_arn=NODEGROUP_ARN,
        expected_asg_arn=ASG,
        **kwargs,
    )


def assert_no_authority(result):
    assert result.karpenter_block_confirmed is False
    assert result.alternative_compute_block_confirmed is False
    assert result.fencing_authorized is False
    assert result.promotion_authorized is False
    assert result.mutation_authorized is False
    assert result.lock_release_authorized is False


def test_complete_observations_have_no_authority():
    result = assess(valid_report())

    assert result.observed_checks_complete
    assert not result.reasons
    assert_no_authority(result)


@pytest.mark.parametrize(
    "label", tuple(REQUIRED_REQUESTS)
)
@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "FAILED"),
        ("pagination_complete", False),
        ("http_status", 403),
        ("request_id", None),
        ("operation", "unexpected_operation"),
        ("started_at", None),
    ],
)
def test_invalid_request(label, field, value):
    report = valid_report()
    report["requests"][label][field] = value

    result = assess(report)

    assert not result.observed_checks_complete
    assert result.reasons
    assert_no_authority(result)


@pytest.mark.parametrize(
    "label", tuple(REQUIRED_REQUESTS)
)
def test_missing_request(label):
    report = valid_report()
    del report["requests"][label]

    result = assess(report)

    assert not result.observed_checks_complete
    assert_no_authority(result)


@pytest.mark.parametrize(
    "field,value",
    [
        ("cluster_arn", "wrong"),
        ("nodegroup_arn", "wrong"),
        ("asg_arn", "wrong"),
        ("cluster", "wrong"),
        ("nodegroup", "wrong"),
        ("nodegroups", []),
        ("nodegroups", [NODEGROUP, "additional"]),
        ("eks_auto_mode_enabled", True),
        ("eks_auto_mode_enabled", None),
        ("eks_auto_mode_enabled", 0),
        ("fargate_profiles", None),
        ("fargate_profiles", ["profile"]),
        ("warm_pool_count", None),
        ("warm_pool_count", 1),
        ("warm_pool_count", False),
        ("scheduled_action_count", None),
        ("scheduled_action_count", 1),
        ("scaling_policy_count", None),
        ("scaling_policy_count", 1),
        ("cluster_tagged_instances", None),
        (
            "cluster_tagged_instances",
            {"i-test": "running"},
        ),
        (
            "cluster_tagged_instances",
            {"i-test": "stopped"},
        ),
        (
            "cluster_tagged_instances",
            {"i-test": "pending"},
        ),
    ],
)
def test_invalid_observation(field, value):
    report = valid_report()
    report[field] = value

    result = assess(report)

    assert not result.observed_checks_complete
    assert_no_authority(result)


@pytest.mark.parametrize("offset", [-31, 60])
def test_invalid_report_age(offset):
    report = valid_report()

    report["collected_at"] = (
        datetime.now(timezone.utc)
        + timedelta(seconds=offset)
    ).isoformat()

    result = assess(report)

    assert not result.observed_checks_complete
    assert_no_authority(result)


@pytest.mark.parametrize(
    "value", [0, 31, True, None, "30"]
)
def test_invalid_age_policy(value):
    result = assess(
        valid_report(),
        max_age_seconds=value,
    )

    assert not result.observed_checks_complete
    assert_no_authority(result)


def test_self_declared_confirmation_is_not_authority():
    report = valid_report()

    for field in (
        "karpenter_block_confirmed",
        "alternative_compute_block_confirmed",
        "persistent_fencing_confirmed",
        "promotion_authorized",
    ):
        report[field] = True

    result = assess(report)

    assert_no_authority(result)


@pytest.mark.parametrize(
    "report", [None, [], True, "invalid"]
)
def test_invalid_report_type(report):
    result = assess(report)

    assert not result.observed_checks_complete
    assert_no_authority(result)
