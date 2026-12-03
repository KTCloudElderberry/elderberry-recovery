from dataclasses import replace
from datetime import datetime, timezone, timedelta
from pathlib import Path
from uuid import uuid4
import sqlite3
import tempfile

import pytest

from test_aws_persistent_fencing_plan_76b1 import build

from app.services.aws_asg_launch_guard import (
    ASGLaunchGuardError,
    IsolatedASGTransport,
    execute_isolated_launch_suspension,
    install_schema,
)


@pytest.fixture
def database():
    with tempfile.TemporaryDirectory(
        prefix="pytest-elderberry-asg76.",
        dir="/tmp",
    ) as directory:
        path = Path(directory) / "asg-launch.sqlite3"

        connection = sqlite3.connect(path)

        try:
            install_schema(connection)
            yield connection
        finally:
            connection.close()


def execute(connection, plan, transport):
    return execute_isolated_launch_suspension(
        connection=connection,
        plan=plan,
        transport=transport,
    )


def status(connection):
    return connection.execute("""
        SELECT status
        FROM asg_launch_attempts
    """).fetchall()


def assert_no_authority(result):
    assert result.promotion_authorized is False
    assert result.fencing_authorized is False
    assert result.scale_authorized is False


def test_success(database):
    plan = build()
    transport = IsolatedASGTransport(plan=plan)

    result = execute(database, plan, transport)

    assert result.status == "VERIFIED"
    assert status(database) == [("VERIFIED",)]

    assert transport.calls == [
        (
            "SuspendProcesses",
            plan.suspend_parameters,
        ),
        (
            "DescribeAutoScalingGroups",
            {"AutoScalingGroupNames": [plan.asg_name]},
        ),
    ]

    assert_no_authority(result)


def test_duplicate_operation(database):
    plan = build()
    transport = IsolatedASGTransport(plan=plan)

    execute(database, plan, transport)

    with pytest.raises(
        ASGLaunchGuardError,
        match="DUPLICATE",
    ):
        execute(database, plan, transport)

    assert len(transport.calls) == 2


def test_new_operation_same_asg(database):
    plan = build()
    transport = IsolatedASGTransport(plan=plan)

    execute(database, plan, transport)

    other = replace(
        plan,
        operation_id=str(uuid4()),
    )

    second = IsolatedASGTransport(plan=other)

    with pytest.raises(
        ASGLaunchGuardError,
        match="DUPLICATE",
    ):
        execute(database, other, second)

    assert second.calls == []


@pytest.mark.parametrize(
    "failure",
    [
        "before",
        "after",
        "readback",
        "missing",
        "identity",
        "not_suspended",
        "malformed",
    ],
)
def test_failure_requires_reconciliation(
    database,
    failure,
):
    plan = build()

    transport = IsolatedASGTransport(
        plan=plan,
        failure=failure,
    )

    result = execute(database, plan, transport)

    assert result.status == "RECONCILE_REQUIRED"

    assert status(database) == [
        ("RECONCILE_REQUIRED",)
    ]

    assert_no_authority(result)

    previous = list(transport.calls)

    with pytest.raises(
        ASGLaunchGuardError,
        match="DUPLICATE",
    ):
        execute(database, plan, transport)

    assert transport.calls == previous


def test_response_loss_retains_suspension(database):
    plan = build()

    transport = IsolatedASGTransport(
        plan=plan,
        failure="after",
    )

    result = execute(database, plan, transport)

    assert transport.suspended is True
    assert result.status == "RECONCILE_REQUIRED"


def test_interrupted_dispatch_not_repeated(database):
    plan = build()

    database.execute("""
        INSERT INTO asg_launch_attempts
        VALUES (?, ?, ?, 'DISPATCHING', ?)
    """, (
        plan.operation_id,
        plan.asg_arn,
        plan.asg_name,
        datetime.now(timezone.utc).isoformat(),
    ))

    database.commit()

    transport = IsolatedASGTransport(plan=plan)

    with pytest.raises(
        ASGLaunchGuardError,
        match="DUPLICATE",
    ):
        execute(database, plan, transport)

    assert transport.calls == []
    assert status(database) == [("DISPATCHING",)]


def test_live_transport_rejected(database):
    plan = build()

    with pytest.raises(
        ASGLaunchGuardError,
        match="LIVE_TRANSPORT_FORBIDDEN",
    ):
        execute(database, plan, object())

    assert status(database) == []


def test_wrong_plan_rejected(database):
    plan = build()
    other = build()

    transport = IsolatedASGTransport(plan=other)

    with pytest.raises(
        ASGLaunchGuardError,
        match="TRANSPORT_PLAN_MISMATCH",
    ):
        execute(database, plan, transport)

    assert transport.calls == []
    assert status(database) == []


def test_stale_plan_rejected(database):
    plan = replace(
        build(),
        planned_at=(
            datetime.now(timezone.utc)
            - timedelta(seconds=31)
        ),
    )

    transport = IsolatedASGTransport(plan=plan)

    with pytest.raises(
        ValueError,
        match="STALE",
    ):
        execute(database, plan, transport)

    assert transport.calls == []


def test_memory_database_rejected():
    connection = sqlite3.connect(":memory:")

    try:
        with pytest.raises(ASGLaunchGuardError):
            install_schema(connection)
    finally:
        connection.close()


def test_active_transaction_rejected(database):
    database.execute("BEGIN")

    try:
        with pytest.raises(
            ASGLaunchGuardError,
            match="TRANSACTION_ALREADY_ACTIVE",
        ):
            install_schema(database)
    finally:
        database.rollback()


def test_attached_database_rejected(database):
    database.execute(
        "ATTACH DATABASE ':memory:' AS extra"
    )

    with pytest.raises(
        ASGLaunchGuardError,
        match="UNEXPECTED_DATABASES",
    ):
        install_schema(database)


def test_dispatch_intent_survives_reopen(database):
    plan = build()

    transport = IsolatedASGTransport(
        plan=plan,
        failure="after",
    )

    execute(database, plan, transport)

    path = database.execute(
        "PRAGMA database_list"
    ).fetchone()[2]

    second = sqlite3.connect(path)

    try:
        new_transport = IsolatedASGTransport(
            plan=plan
        )

        with pytest.raises(
            ASGLaunchGuardError,
            match="DUPLICATE",
        ):
            execute(second, plan, new_transport)

        assert new_transport.calls == []
    finally:
        second.close()
