import pytest

from test_aws_persistent_fencing_plan_76b1 import build
from test_aws_asg_launch_guard_76b2 import database

from app.services.aws_asg_launch_guard import (
    IsolatedASGTransport,
    execute_isolated_launch_suspension,
)

from app.services.aws_eks_scale_guard import (
    IsolatedEKSTransport,
    install_scale_schema,
    submit_isolated_scale,
    poll_isolated_scale,
)


@pytest.fixture
def context(database):
    install_scale_schema(database)

    plan = build()
    asg = IsolatedASGTransport(plan=plan)
    eks = IsolatedEKSTransport(plan=plan)

    return database, plan, asg, eks


def launch(context):
    connection, plan, asg, eks = context

    return execute_isolated_launch_suspension(
        connection=connection,
        plan=plan,
        transport=asg,
    )


def submit(context):
    connection, plan, asg, eks = context

    return submit_isolated_scale(
        connection=connection,
        plan=plan,
        asg_transport=asg,
        eks_transport=eks,
    )


def poll(context):
    connection, plan, asg, eks = context

    return poll_isolated_scale(
        connection=connection,
        plan=plan,
        asg_transport=asg,
        eks_transport=eks,
    )


def rows(context):
    return context[0].execute("""
        SELECT status, update_id
        FROM eks_scale_attempts
    """).fetchall()


def assert_no_authority(result):
    assert result.fencing_authorized is False
    assert result.promotion_authorized is False
    assert result.lock_release_authorized is False


def test_success(context):
    assert launch(context).status == "VERIFIED"

    result = submit(context)

    assert result.status == "SUBMITTED"
    assert result.update_id is not None

    final = poll(context)

    assert final.status == "UPDATE_SUCCEEDED"
    assert final.update_id == result.update_id

    assert rows(context) == [
        ("UPDATE_SUCCEEDED", result.update_id)
    ]

    assert_no_authority(final)


def test_missing_asg_record(context):
    with pytest.raises(
        PermissionError,
        match="ASG_DURABLE",
    ):
        submit(context)

    assert context[3].calls == []
    assert rows(context) == []


def test_asg_resumed_before_submission(context):
    launch(context)
    context[2].suspended = False

    with pytest.raises(
        PermissionError,
        match="ASG_LAUNCH_BOUNDARY",
    ):
        submit(context)

    assert context[3].calls == []
    assert rows(context) == []


def test_asg_resumed_before_poll(context):
    launch(context)
    submit(context)

    context[2].suspended = False

    assert poll(context).status == (
        "RECONCILE_REQUIRED"
    )

    assert len(context[3].calls) == 1


def test_duplicate_submission(context):
    launch(context)
    submit(context)

    with pytest.raises(
        PermissionError,
        match="DUPLICATE_SCALE",
    ):
        submit(context)

    assert len(context[3].calls) == 1


@pytest.mark.parametrize(
    "failure",
    ["before", "after", "invalid_response"],
)
def test_submission_failure(context, failure):
    launch(context)
    context[3].failure = failure

    result = submit(context)

    assert result.status == "RECONCILE_REQUIRED"
    assert_no_authority(result)

    with pytest.raises(PermissionError):
        submit(context)

    assert len(context[3].calls) == 1


@pytest.mark.parametrize(
    "failure",
    ["poll", "wrong_update", "update_errors"],
)
def test_poll_failure(context, failure):
    launch(context)
    submit(context)

    context[3].failure = failure

    result = poll(context)

    assert result.status == "RECONCILE_REQUIRED"
    assert_no_authority(result)


@pytest.mark.parametrize(
    "status",
    ["Failed", "Cancelled", "Unknown", None],
)
def test_unsuccessful_update(context, status):
    launch(context)
    submit(context)

    context[3].update_status = status

    assert poll(context).status == (
        "RECONCILE_REQUIRED"
    )


def test_in_progress_then_success(context):
    launch(context)
    initial = submit(context)

    context[3].update_status = "InProgress"

    pending = poll(context)

    assert pending.status == "SUBMITTED"
    assert pending.update_id == initial.update_id

    context[3].update_status = "Successful"

    assert poll(context).status == (
        "UPDATE_SUCCEEDED"
    )

    calls = [
        name
        for name, parameters in context[3].calls
    ]

    assert calls.count("UpdateNodegroupConfig") == 1
    assert calls.count("DescribeUpdate") == 2


def test_poll_without_submission(context):
    launch(context)

    with pytest.raises(
        PermissionError,
        match="POLLABLE",
    ):
        poll(context)

    assert context[3].calls == []


def test_live_transport_rejected(context):
    launch(context)

    connection, plan, asg, eks = context

    with pytest.raises(
        PermissionError,
        match="LIVE_OR_UNBOUND",
    ):
        submit_isolated_scale(
            connection=connection,
            plan=plan,
            asg_transport=asg,
            eks_transport=object(),
        )

    assert rows(context) == []


def test_interrupted_dispatch_blocks_retry(context):
    launch(context)

    connection, plan, asg, eks = context

    connection.execute("""
        INSERT INTO eks_scale_attempts
        VALUES (?, ?, ?, 'DISPATCHING', NULL, 'test')
    """, (
        plan.operation_id,
        plan.asg_arn,
        plan.nodegroup_arn,
    ))

    connection.commit()

    with pytest.raises(
        PermissionError,
        match="DUPLICATE_SCALE",
    ):
        submit(context)

    with pytest.raises(PermissionError):
        poll(context)

    assert eks.calls == []


def test_terminal_update_cannot_resubmit(context):
    launch(context)
    submit(context)
    poll(context)

    with pytest.raises(PermissionError):
        submit(context)

    with pytest.raises(PermissionError):
        poll(context)

    assert len(context[3].calls) == 2


def test_local_sdk_poll_contract(context):
    from botocore.session import get_session
    from botocore.validate import validate_parameters

    launch(context)
    submit(context)
    poll(context)

    operation = (
        get_session()
        .get_service_model("eks")
        .operation_model("DescribeUpdate")
    )

    validate_parameters(
        context[3].calls[-1][1],
        operation.input_shape,
    )
