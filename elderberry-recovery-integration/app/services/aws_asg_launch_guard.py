"""Isolated ASG Launch suspension execution boundary.

No production transport or recovery authority.
Interrupted requests require reconciliation.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import sqlite3

from app.services.aws_persistent_fencing_plan import (
    PersistentFencingPlan,
    build_persistent_fencing_plan,
)


class ASGLaunchGuardError(PermissionError):
    pass


@dataclass(frozen=True)
class ASGLaunchResult:
    status: str
    operation_id: str

    @property
    def promotion_authorized(self):
        return False

    @property
    def fencing_authorized(self):
        return False

    @property
    def scale_authorized(self):
        return False


class IsolatedASGTransport:
    """Test-only transport without network access."""

    def __init__(self, *, plan, failure=None):
        self.plan = plan
        self.failure = failure
        self.calls = []
        self.suspended = False

    def suspend_processes(self, **parameters):
        self.calls.append(
            ("SuspendProcesses", parameters)
        )

        if parameters != self.plan.suspend_parameters:
            raise ASGLaunchGuardError(
                "UNEXPECTED_PARAMETERS"
            )

        if self.failure == "before":
            raise TimeoutError("Synthetic failure")

        self.suspended = True

        if self.failure == "after":
            raise TimeoutError("Synthetic response loss")

        return {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
        }

    def describe_auto_scaling_groups(self, **parameters):
        self.calls.append(
            ("DescribeAutoScalingGroups", parameters)
        )

        if self.failure == "readback":
            raise TimeoutError("Synthetic readback failure")

        if self.failure == "missing":
            return {"AutoScalingGroups": []}

        group = {
            "AutoScalingGroupName": self.plan.asg_name,
            "AutoScalingGroupARN": self.plan.asg_arn,
            "SuspendedProcesses": (
                [{"ProcessName": "Launch"}]
                if self.suspended
                else []
            ),
        }

        if self.failure == "identity":
            group["AutoScalingGroupARN"] = "wrong-arn"

        if self.failure == "not_suspended":
            group["SuspendedProcesses"] = []

        if self.failure == "malformed":
            group["SuspendedProcesses"] = None

        return {"AutoScalingGroups": [group]}


def require(condition, reason):
    if not condition:
        raise ASGLaunchGuardError(reason)


def assert_isolated_database(connection):
    require(
        type(connection) is sqlite3.Connection,
        "INVALID_CONNECTION",
    )

    require(
        not connection.in_transaction,
        "TRANSACTION_ALREADY_ACTIVE",
    )

    databases = connection.execute(
        "PRAGMA database_list"
    ).fetchall()

    require(
        len(databases) == 1
        and databases[0][1] == "main",
        "UNEXPECTED_DATABASES",
    )

    path = Path(databases[0][2])

    require(
        path.is_absolute()
        and path.resolve() == path
        and path.parent.parent == Path("/tmp")
        and path.parent.name.startswith(
            "pytest-elderberry-"
        )
        and path.name == "asg-launch.sqlite3",
        "ISOLATED_DATABASE_REQUIRED",
    )


def install_schema(connection):
    assert_isolated_database(connection)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS asg_launch_attempts (
            operation_id TEXT PRIMARY KEY,
            asg_arn TEXT NOT NULL UNIQUE,
            asg_name TEXT NOT NULL,
            status TEXT NOT NULL CHECK (
                status IN (
                    'DISPATCHING',
                    'RESULT_RECORDED',
                    'VERIFIED',
                    'RECONCILE_REQUIRED'
                )
            ),
            created_at TEXT NOT NULL
        )
    """)

    connection.commit()


def validate_plan(plan):
    require(
        type(plan) is PersistentFencingPlan,
        "INVALID_PLAN",
    )

    rebuilt = build_persistent_fencing_plan(
        operation_id=plan.operation_id,
        cluster_arn=plan.cluster_arn,
        nodegroup_arn=plan.nodegroup_arn,
        asg_arn=plan.asg_arn,
        asg_name=plan.asg_name,
        original_max_size=plan.original_max_size,
        original_instance_ids=plan.original_instance_ids,
        observed_at=plan.planned_at,
    )

    require(
        rebuilt.suspend_parameters
        == plan.suspend_parameters,
        "PLAN_PARAMETER_MISMATCH",
    )


def transition(connection, plan, previous, target):
    assert_isolated_database(connection)

    try:
        connection.execute("BEGIN IMMEDIATE")

        cursor = connection.execute("""
            UPDATE main.asg_launch_attempts
            SET status = ?
            WHERE operation_id = ?
              AND asg_arn = ?
              AND status = ?
        """, (
            target,
            plan.operation_id,
            plan.asg_arn,
            previous,
        ))

        require(
            cursor.rowcount == 1,
            "INVALID_STATE_TRANSITION",
        )

        connection.commit()

    except BaseException:
        connection.rollback()
        raise


def execute_isolated_launch_suspension(
    *,
    connection,
    plan,
    transport,
):
    assert_isolated_database(connection)
    validate_plan(plan)

    require(
        type(transport) is IsolatedASGTransport,
        "LIVE_TRANSPORT_FORBIDDEN",
    )

    require(
        transport.plan == plan,
        "TRANSPORT_PLAN_MISMATCH",
    )

    try:
        connection.execute("BEGIN IMMEDIATE")

        connection.execute("""
            INSERT INTO main.asg_launch_attempts (
                operation_id,
                asg_arn,
                asg_name,
                status,
                created_at
            )
            VALUES (?, ?, ?, 'DISPATCHING', ?)
        """, (
            plan.operation_id,
            plan.asg_arn,
            plan.asg_name,
            datetime.now(timezone.utc).isoformat(),
        ))

        connection.commit()

    except sqlite3.IntegrityError:
        connection.rollback()

        raise ASGLaunchGuardError(
            "DUPLICATE_OR_EXISTING_ATTEMPT"
        ) from None

    except BaseException:
        connection.rollback()
        raise

    state = "DISPATCHING"

    try:
        response = transport.suspend_processes(
            **plan.suspend_parameters
        )

        require(
            type(response) is dict
            and type(
                response.get("ResponseMetadata")
            ) is dict
            and response["ResponseMetadata"].get(
                "HTTPStatusCode"
            ) == 200,
            "INVALID_SUBMISSION_RESPONSE",
        )

        transition(
            connection,
            plan,
            state,
            "RESULT_RECORDED",
        )

        state = "RESULT_RECORDED"

        response = transport.describe_auto_scaling_groups(
            AutoScalingGroupNames=[plan.asg_name]
        )

        require(
            type(response) is dict,
            "INVALID_READBACK",
        )

        groups = response.get("AutoScalingGroups")

        require(
            type(groups) is list
            and len(groups) == 1
            and type(groups[0]) is dict,
            "INVALID_ASG_INVENTORY",
        )

        group = groups[0]

        require(
            group.get("AutoScalingGroupName")
            == plan.asg_name
            and group.get("AutoScalingGroupARN")
            == plan.asg_arn,
            "ASG_IDENTITY_MISMATCH",
        )

        processes = group.get("SuspendedProcesses")

        require(
            type(processes) is list
            and all(
                type(item) is dict
                and type(item.get("ProcessName")) is str
                for item in processes
            ),
            "INVALID_SUSPENDED_PROCESSES",
        )

        names = [
            item["ProcessName"]
            for item in processes
        ]

        require(
            names.count("Launch") == 1,
            "LAUNCH_SUSPENSION_NOT_CONFIRMED",
        )

        require(
            "Terminate" not in names,
            "TERMINATION_PROCESS_SUSPENDED",
        )

        transition(
            connection,
            plan,
            state,
            "VERIFIED",
        )

        return ASGLaunchResult(
            status="VERIFIED",
            operation_id=plan.operation_id,
        )

    except Exception:
        transition(
            connection,
            plan,
            state,
            "RECONCILE_REQUIRED",
        )

        return ASGLaunchResult(
            status="RECONCILE_REQUIRED",
            operation_id=plan.operation_id,
        )
