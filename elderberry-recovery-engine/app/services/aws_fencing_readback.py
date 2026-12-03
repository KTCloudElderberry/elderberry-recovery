"""Independent read-only AWS fencing assessment.

Capacity observations do not establish persistent write fencing.
"""

from dataclasses import dataclass
from datetime import datetime, timezone, timedelta

from app.services.aws_fencing_plan import (
    AWSFencingPlan,
    assess_update,
    assess_fencing,
)


@dataclass(frozen=True)
class AWSFencingReadback:
    checked_at: datetime
    update_successful: bool
    capacity_zero_observed: bool
    original_instances_terminated: bool
    asg_empty_observed: bool
    reason: str

    @property
    def persistent_fence_confirmed(self):
        return False

    @property
    def write_block_confirmed(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


def collect_aws_fencing_readback(
    *,
    plan,
    update_id,
    read_clients,
    process_lock,
    context_guard,
):
    if type(plan) is not AWSFencingPlan:
        raise ValueError("Invalid fencing plan")

    if not callable(context_guard):
        raise ValueError("Missing context guard")

    def guard():
        process_lock.assert_owned()

        if context_guard() is not True:
            raise RuntimeError("Recovery context changed")

        process_lock.assert_owned()

    def unknown(reason):
        return AWSFencingReadback(
            checked_at=datetime.now(timezone.utc),
            update_successful=False,
            capacity_zero_observed=False,
            original_instances_terminated=False,
            asg_empty_observed=False,
            reason=reason,
        )

    def snapshot():
        guard()

        discovery = read_clients.discovery()
        cluster = discovery.cluster()
        groups = discovery.nodegroups()

        if len(groups) != 1:
            raise RuntimeError(
                "Unexpected managed nodegroup inventory"
            )

        group = groups[0]

        if group.arn != plan.nodegroup_arn:
            raise RuntimeError("Fencing target changed")

        instances = discovery.instances(group)
        asgs = discovery.autoscaling_groups(group)

        guard()

        return cluster, group, instances, asgs

    guard()

    started_at = datetime.now(timezone.utc)

    try:
        response = read_clients.describe_update(
            nodegroup_name=plan.nodegroup_name,
            update_id=update_id,
        )

        if response["ResponseMetadata"]["HTTPStatusCode"] != 200:
            return unknown("AWS_UPDATE_READBACK_FAILED")

        update = assess_update(
            expected_update_id=update_id,
            response=response,
        )

        if (
            update.successful is not True
            or update.completed is not True
            or update.reconcile_required is not False
        ):
            return unknown("AWS_UPDATE_NOT_CONFIRMED")

        first = snapshot()
        second = snapshot()

        if first != second:
            return unknown("AWS_RESOURCE_STATE_CHANGED")

        checked_at = datetime.now(timezone.utc)

        if not (
            timedelta(0)
            <= checked_at - started_at
            <= timedelta(seconds=30)
        ):
            return unknown("AWS_READBACK_STALE")

        cluster, group, instances, asgs = second

        assessment = assess_fencing(
            plan=plan,
            cluster=cluster,
            nodegroup=group,
            instances=instances,
            asgs=asgs,
            observed_at=checked_at,
        )

        guard()

        return AWSFencingReadback(
            checked_at=checked_at,
            update_successful=True,
            capacity_zero_observed=(
                assessment.capacity_zero_observed
            ),
            original_instances_terminated=(
                assessment.original_instances_terminated
            ),
            asg_empty_observed=(
                assessment.asg_empty_observed
            ),
            reason=assessment.reason,
        )

    except Exception:
        guard()
        return unknown("AWS_READBACK_UNAVAILABLE")
