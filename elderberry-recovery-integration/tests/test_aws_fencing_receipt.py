from datetime import datetime, timedelta, timezone
from dataclasses import replace
from uuid import uuid4

import pytest

from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionStatus,
)
from app.services.aws_fencing_plan import AWSFencingPlan
from app.services.aws_fencing_receipt import (
    parse_submission_response,
)


@pytest.fixture
def context():
    now = datetime.now(timezone.utc)

    arn = (
        "arn:aws:eks:ap-northeast-2:123456789012:"
        "nodegroup/example-eks-cluster/test-group/test-id"
    )

    request = FencingRequest(
        event_id="test-event",
        incident_id="test-incident",
        operation_id="test-operation",
        target_id=arn,
        requested_at=now-timedelta(seconds=2),
    )

    plan = AWSFencingPlan(
        operation_id=request.operation_id,
        cluster_arn=(
            "arn:aws:eks:ap-northeast-2:123456789012:"
            "cluster/example-eks-cluster"
        ),
        cluster_created_at=now-timedelta(days=1),
        nodegroup_arn=arn,
        nodegroup_name="test-group",
        original_max_size=2,
        original_instance_ids=("i-test",),
        asg_names=("test-asg",),
        client_request_token="a"*64,
        planned_at=now-timedelta(seconds=1),
    )

    response = {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
        "update": {
            "id": str(uuid4()),
            "type": "ConfigUpdate",
            "status": "InProgress",
            "errors": [],
        },
    }

    return {
        "request": request,
        "plan": plan,
        "response": response,
        "dispatch_recorded_at": now,
    }


@pytest.mark.parametrize(
    "status", ["InProgress", "Successful"]
)
def test_accepted(context, status):
    context["response"]["update"]["status"] = status

    receipt = parse_submission_response(**context)

    assert receipt.result.status is (
        FencingExecutionStatus.REQUESTED
    )
    assert receipt.update_id == (
        context["response"]["update"]["id"]
    )
    assert receipt.evidence_reference == (
        "aws:eks:update:" + receipt.update_id
    )
    assert not receipt.reconcile_required
    assert not receipt.retry_allowed
    assert not receipt.promotion_authorized
    assert not receipt.lock_release_allowed


@pytest.mark.parametrize(
    "status", ["Failed", "Cancelled"]
)
def test_terminal_failure_preserves_id(context, status):
    context["response"]["update"]["status"] = status

    receipt = parse_submission_response(**context)

    assert receipt.result.status is (
        FencingExecutionStatus.UNKNOWN
    )
    assert receipt.update_id is not None
    assert receipt.reconcile_required
    assert not receipt.retry_allowed


@pytest.mark.parametrize(
    "field,value",
    [
        ("id", None),
        ("id", ""),
        ("id", "invalid"),
        ("id", 123),
        ("type", "OtherUpdate"),
        ("status", "Unknown"),
        ("status", None),
        ("errors", None),
        ("errors", {}),
    ],
)
def test_invalid_update(context, field, value):
    context["response"]["update"][field] = value

    receipt = parse_submission_response(**context)

    assert receipt.result.status is (
        FencingExecutionStatus.UNKNOWN
    )
    assert receipt.reconcile_required
    assert not receipt.promotion_authorized


@pytest.mark.parametrize(
    "response",
    [None, [], {}, {"update": {}}, "invalid"],
)
def test_invalid_response(context, response):
    context["response"] = response

    receipt = parse_submission_response(**context)

    assert receipt.reconcile_required
    assert receipt.update_id is None


@pytest.mark.parametrize(
    "code", [400, 403, 500, "200", True]
)
def test_invalid_http_status(context, code):
    context["response"]["ResponseMetadata"][
        "HTTPStatusCode"
    ] = code

    assert parse_submission_response(
        **context
    ).reconcile_required


def test_reported_errors(context):
    context["response"]["update"]["errors"] = [
        {"errorCode": "SyntheticError"}
    ]

    receipt = parse_submission_response(**context)

    assert receipt.reconcile_required
    assert receipt.update_id is not None


@pytest.mark.parametrize(
    "field,value",
    [
        ("operation_id", "different-operation"),
        ("nodegroup_arn", "different-target"),
    ],
)
def test_plan_mismatch(context, field, value):
    context["plan"] = replace(
        context["plan"], **{field: value}
    )

    with pytest.raises(ValueError):
        parse_submission_response(**context)


def test_future_dispatch(context):
    context["dispatch_recorded_at"] += (
        timedelta(seconds=60)
    )

    with pytest.raises(ValueError):
        parse_submission_response(**context)


def test_dispatch_predates_plan(context):
    context["dispatch_recorded_at"] -= (
        timedelta(seconds=10)
    )

    with pytest.raises(ValueError):
        parse_submission_response(**context)


def test_expired_request_preserves_update_id(context):
    context["request"] = context["request"].model_copy(
        update={
            "requested_at":
                context["request"].requested_at
                - timedelta(seconds=60)
        }
    )

    receipt = parse_submission_response(**context)

    assert receipt.reconcile_required
    assert receipt.update_id is not None
    assert receipt.result.status is (
        FencingExecutionStatus.UNKNOWN
    )
    assert not receipt.retry_allowed
