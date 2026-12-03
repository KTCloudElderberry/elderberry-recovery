"""Offline fencing execution boundary tests."""

from dataclasses import replace
from datetime import datetime, timezone, timedelta
from uuid import uuid4

import pytest

from app.models.primary_fencing import FencingRequest

from app.services.aws_fencing_plan import (
    AWSFencingPlan,
)

from app.services.aws_fencing_execution import (
    AWSFencingExecutionDecision,
    AWSFencingExecutionError,
    validate_execution_plan,
)


@pytest.fixture
def context():

    now = datetime.now(timezone.utc)

    group_arn = (
        "arn:aws:eks:ap-northeast-2:"
        "123456789012:nodegroup/"
        "example-eks-cluster/synthetic-group/"
        + str(uuid4())
    )

    request = FencingRequest(
        event_id="synthetic-event",
        incident_id="synthetic-incident",
        operation_id=str(uuid4()),
        target_id=group_arn,
        requested_at=now - timedelta(seconds=2),
    )

    plan = AWSFencingPlan(
        operation_id=request.operation_id,
        cluster_arn=(
            "arn:aws:eks:ap-northeast-2:"
            "123456789012:cluster/example-eks-cluster"
        ),
        cluster_created_at=now - timedelta(days=1),
        nodegroup_arn=group_arn,
        nodegroup_name="synthetic-group",
        original_max_size=2,
        original_instance_ids=("i-synthetic",),
        asg_names=("synthetic-asg",),
        client_request_token="a" * 64,
        planned_at=now - timedelta(seconds=1),
    )

    return request, plan


def test_execution_parameters(context):

    request, plan = context

    parameters = validate_execution_plan(
        request=request,
        plan=plan,
    )

    assert parameters["clusterName"] == "example-eks-cluster"

    assert parameters["nodegroupName"] == "synthetic-group"

    assert parameters["scalingConfig"] == {
        "minSize": 0,
        "maxSize": 2,
        "desiredSize": 0,
    }

    assert parameters["clientRequestToken"] == "a" * 64


def test_parameter_copy(context):

    request, plan = context

    parameters = validate_execution_plan(
        request=request,
        plan=plan,
    )

    parameters["scalingConfig"]["desiredSize"] = 2

    assert validate_execution_plan(
        request=request,
        plan=plan,
    )["scalingConfig"]["desiredSize"] == 0


@pytest.mark.parametrize(
    "changes",
    [
        {"operation_id": "different-operation"},
        {"nodegroup_arn": "different-target"},
        {
            "planned_at":
                datetime.now(timezone.utc)
                + timedelta(days=1)
        },
        {
            "planned_at":
                datetime.now(timezone.utc)
                - timedelta(days=1)
        },
        {
            "planned_at":
                datetime.now()
        },
    ],
)
def test_invalid_plan(context, changes):

    request, plan = context

    with pytest.raises(AWSFencingExecutionError):

        validate_execution_plan(
            request=request,
            plan=replace(plan, **changes),
        )


def test_stale_request(context):

    request, plan = context

    stale = request.model_copy(update={
        "requested_at":
            datetime.now(timezone.utc)
            - timedelta(seconds=31)
    })

    with pytest.raises(AWSFencingExecutionError):

        validate_execution_plan(
            request=stale,
            plan=plan,
        )


@pytest.mark.parametrize(
    "request_value, plan_value",
    [
        (None, None),
        ({}, {}),
        (object(), object()),
    ],
)
def test_invalid_types(request_value, plan_value):

    with pytest.raises(AWSFencingExecutionError):

        validate_execution_plan(
            request=request_value,
            plan=plan_value,
        )


@pytest.mark.parametrize(
    "reconcile", [True, False]
)
def test_no_live_authority(reconcile):

    result = AWSFencingExecutionDecision(
        reason="Synthetic execution",
        receipt_persisted=True,
        journal_result_persisted=not reconcile,
        reconcile_required=reconcile,
    )

    assert result.live_mutation_authorized is False
    assert result.retry_authorized is False
    assert result.promotion_authorized is False
    assert result.lock_release_authorized is False
