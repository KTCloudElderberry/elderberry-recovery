"""Isolated EKS scale submission and polling boundary.

No live AWS transport, fencing authority,
promotion authority or lock release authority.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID

from app.services.aws_asg_launch_guard import (
    IsolatedASGTransport,
    assert_isolated_database,
    validate_plan,
    require,
)


@dataclass(frozen=True)
class EKSScaleResult:
    operation_id: str
    status: str
    update_id: str | None = None

    @property
    def fencing_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


class IsolatedEKSTransport:
    def __init__(
        self,
        *,
        plan,
        failure=None,
        update_status="Successful",
    ):
        self.plan = plan
        self.failure = failure
        self.update_status = update_status
        self.calls = []
        self.submitted = False
        self.update_id = (
            "00000000-0000-4000-8000-000000000001"
        )

    def update_nodegroup_config(self, **parameters):
        self.calls.append(
            ("UpdateNodegroupConfig", parameters)
        )

        require(
            parameters == self.plan.scale_parameters,
            "UNEXPECTED_SCALE_PARAMETERS",
        )

        if self.failure == "before":
            raise TimeoutError("Synthetic failure")

        self.submitted = True

        if self.failure == "after":
            raise TimeoutError("Synthetic response loss")

        if self.failure == "invalid_response":
            return {}

        return {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
            "update": {
                "id": self.update_id,
                "type": "ConfigUpdate",
                "status": "InProgress",
            },
        }

    def describe_update(self, **parameters):
        self.calls.append(
            ("DescribeUpdate", parameters)
        )

        if self.failure == "poll":
            raise TimeoutError("Synthetic poll failure")

        update_id = self.update_id

        if self.failure == "wrong_update":
            update_id = (
                "00000000-0000-4000-8000-000000000002"
            )

        return {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
            "update": {
                "id": update_id,
                "type": "ConfigUpdate",
                "status": self.update_status,
                "errors": (
                    [{"errorCode": "SyntheticError"}]
                    if self.failure == "update_errors"
                    else []
                ),
            },
        }


def install_scale_schema(connection):
    assert_isolated_database(connection)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS eks_scale_attempts (
            operation_id TEXT PRIMARY KEY,
            asg_arn TEXT NOT NULL UNIQUE,
            nodegroup_arn TEXT NOT NULL,
            status TEXT NOT NULL CHECK (
                status IN (
                    'DISPATCHING',
                    'SUBMITTED',
                    'UPDATE_SUCCEEDED',
                    'RECONCILE_REQUIRED'
                )
            ),
            update_id TEXT,
            created_at TEXT NOT NULL
        )
    """)

    connection.commit()


def assert_launch_verified(
    connection,
    plan,
    asg_transport,
):
    assert_isolated_database(connection)

    require(
        type(asg_transport) is IsolatedASGTransport
        and asg_transport.plan == plan,
        "INVALID_ASG_TRANSPORT",
    )

    rows = connection.execute("""
        SELECT operation_id, asg_arn, asg_name, status
        FROM main.asg_launch_attempts
        WHERE operation_id = ?
    """, (plan.operation_id,)).fetchall()

    require(
        rows == [(
            plan.operation_id,
            plan.asg_arn,
            plan.asg_name,
            "VERIFIED",
        )],
        "ASG_DURABLE_VERIFICATION_REQUIRED",
    )

    response = (
        asg_transport.describe_auto_scaling_groups(
            AutoScalingGroupNames=[plan.asg_name]
        )
    )

    require(
        type(response) is dict,
        "INVALID_ASG_READBACK",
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
        group.get("AutoScalingGroupARN")
        == plan.asg_arn
        and group.get("AutoScalingGroupName")
        == plan.asg_name,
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
        names.count("Launch") == 1
        and "Terminate" not in names,
        "ASG_LAUNCH_BOUNDARY_UNCONFIRMED",
    )


def validate_update_id(value):
    require(
        type(value) is str,
        "INVALID_UPDATE_ID",
    )

    try:
        parsed = UUID(value)
    except ValueError:
        raise PermissionError(
            "INVALID_UPDATE_ID"
        ) from None

    require(
        str(parsed) == value and parsed.int != 0,
        "INVALID_UPDATE_ID",
    )


def transition(
    connection,
    plan,
    previous,
    target,
    update_id,
):
    assert_isolated_database(connection)

    try:
        connection.execute("BEGIN IMMEDIATE")

        cursor = connection.execute("""
            UPDATE main.eks_scale_attempts
            SET status = ?, update_id = ?
            WHERE operation_id = ?
              AND asg_arn = ?
              AND nodegroup_arn = ?
              AND status = ?
        """, (
            target,
            update_id,
            plan.operation_id,
            plan.asg_arn,
            plan.nodegroup_arn,
            previous,
        ))

        require(
            cursor.rowcount == 1,
            "INVALID_SCALE_TRANSITION",
        )

        connection.commit()

    except BaseException:
        connection.rollback()
        raise


def validate_transport(plan, transport):
    require(
        type(transport) is IsolatedEKSTransport
        and transport.plan == plan,
        "LIVE_OR_UNBOUND_EKS_TRANSPORT",
    )


def extract_update(response):
    require(
        type(response) is dict
        and type(
            response.get("ResponseMetadata")
        ) is dict
        and response["ResponseMetadata"].get(
            "HTTPStatusCode"
        ) == 200
        and type(response.get("update")) is dict,
        "INVALID_EKS_RESPONSE",
    )

    update = response["update"]

    validate_update_id(update.get("id"))

    require(
        update.get("type") == "ConfigUpdate",
        "UNEXPECTED_UPDATE_TYPE",
    )

    return update


def submit_isolated_scale(
    *,
    connection,
    plan,
    asg_transport,
    eks_transport,
):
    assert_isolated_database(connection)
    validate_plan(plan)
    validate_transport(plan, eks_transport)

    assert_launch_verified(
        connection,
        plan,
        asg_transport,
    )

    try:
        connection.execute("BEGIN IMMEDIATE")

        require(
            not connection.execute("""
                SELECT 1
                FROM main.eks_scale_attempts
                WHERE operation_id = ?
                   OR asg_arn = ?
            """, (
                plan.operation_id,
                plan.asg_arn,
            )).fetchall(),
            "DUPLICATE_SCALE_ATTEMPT",
        )

        connection.execute("""
            INSERT INTO main.eks_scale_attempts
            VALUES (?, ?, ?, 'DISPATCHING', NULL, ?)
        """, (
            plan.operation_id,
            plan.asg_arn,
            plan.nodegroup_arn,
            datetime.now(timezone.utc).isoformat(),
        ))

        connection.commit()

    except BaseException:
        connection.rollback()
        raise

    update_id = None

    try:
        response = (
            eks_transport.update_nodegroup_config(
                **plan.scale_parameters
            )
        )

        update = extract_update(response)
        update_id = update["id"]

        require(
            update.get("status") in (
                "InProgress",
                "Successful",
            ),
            "UNEXPECTED_SUBMISSION_STATUS",
        )

    except Exception:
        transition(
            connection,
            plan,
            "DISPATCHING",
            "RECONCILE_REQUIRED",
            update_id,
        )

        return EKSScaleResult(
            plan.operation_id,
            "RECONCILE_REQUIRED",
            update_id,
        )

    transition(
        connection,
        plan,
        "DISPATCHING",
        "SUBMITTED",
        update_id,
    )

    return EKSScaleResult(
        plan.operation_id,
        "SUBMITTED",
        update_id,
    )


def poll_isolated_scale(
    *,
    connection,
    plan,
    asg_transport,
    eks_transport,
):
    assert_isolated_database(connection)
    validate_transport(plan, eks_transport)

    rows = connection.execute("""
        SELECT status, update_id
        FROM main.eks_scale_attempts
        WHERE operation_id = ?
          AND asg_arn = ?
          AND nodegroup_arn = ?
    """, (
        plan.operation_id,
        plan.asg_arn,
        plan.nodegroup_arn,
    )).fetchall()

    require(
        len(rows) == 1
        and rows[0][0] == "SUBMITTED",
        "POLLABLE_SUBMISSION_REQUIRED",
    )

    update_id = rows[0][1]
    validate_update_id(update_id)

    try:
        assert_launch_verified(
            connection,
            plan,
            asg_transport,
        )

        response = eks_transport.describe_update(
            name=plan.scale_parameters["clusterName"],
            nodegroupName=(
                plan.scale_parameters["nodegroupName"]
            ),
            updateId=update_id,
        )

        update = extract_update(response)

        require(
            update["id"] == update_id,
            "UPDATE_ID_MISMATCH",
        )

        require(
            type(update.get("errors")) is list
            and not update["errors"],
            "EKS_UPDATE_ERRORS",
        )

        status = update.get("status")

        if status == "InProgress":
            return EKSScaleResult(
                plan.operation_id,
                "SUBMITTED",
                update_id,
            )

        require(
            status == "Successful",
            "EKS_UPDATE_NOT_SUCCESSFUL",
        )

    except Exception:
        transition(
            connection,
            plan,
            "SUBMITTED",
            "RECONCILE_REQUIRED",
            update_id,
        )

        return EKSScaleResult(
            plan.operation_id,
            "RECONCILE_REQUIRED",
            update_id,
        )

    transition(
        connection,
        plan,
        "SUBMITTED",
        "UPDATE_SUCCEEDED",
        update_id,
    )

    return EKSScaleResult(
        plan.operation_id,
        "UPDATE_SUCCEEDED",
        update_id,
    )
