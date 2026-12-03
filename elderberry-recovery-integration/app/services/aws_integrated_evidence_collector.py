"""Read-only integrated AWS evidence collection.

Observation only. Never grants recovery authority.
"""

from datetime import datetime, timezone
from uuid import UUID

from app.services.aws_client_factory import (
    create_aws_read_clients,
)
from app.services.aws_guarded_evidence_collection import (
    GuardedEvidenceCollection,
)
from app.services.aws_persistent_fencing_plan import (
    PersistentFencingPlan,
)
from app.services.aws_persistent_fencing_evidence_provider import (
    assess_integrated_fencing_evidence,
)


def collect_integrated_evidence(
    *,
    session,
    plan,
    expected_update_id,
    process_lock,
    context_guard,
):
    if type(plan) is not PersistentFencingPlan:
        raise ValueError("INVALID_PLAN")

    if (
        type(expected_update_id) is not str
        or str(UUID(expected_update_id)) != expected_update_id
        or UUID(expected_update_id).int == 0
    ):
        raise ValueError("INVALID_UPDATE_ID")

    collector = GuardedEvidenceCollection(
        process_lock=process_lock,
        context_guard=context_guard,
    )

    requests = {}
    observations = {}

    cluster = plan.scale_parameters["clusterName"]
    nodegroup = plan.scale_parameters["nodegroupName"]
    asg = plan.asg_name

    with create_aws_read_clients(session=session) as clients:

        def read(
            label,
            service,
            operation,
            parameters,
            item_key=None,
            token=None,
        ):
            observation = collector.collect(
                method=getattr(
                    clients._get(service), operation
                ),
                parameters=parameters,
                item_key=item_key,
                request_token=token,
                response_token=token,
            )

            observations[label] = observation

            requests[label] = {
                "service": service,
                "operation": operation,
                "status": "SUCCESS",
                "http_status": 200,
                "pagination_complete": True,
                "request_id": observation.request_ids[0],
                "request_ids": observation.request_ids,
                "started_at": observation.started_at.isoformat(),
                "finished_at": observation.finished_at.isoformat(),
            }

            result = dict(observation.pages[-1])

            if item_key is not None:
                result[item_key] = [
                    item
                    for page in observation.pages
                    for item in page[item_key]
                ]

            return result

        update = read(
            "EKS update", "eks", "describe_update",
            {
                "name": cluster,
                "nodegroupName": nodegroup,
                "updateId": expected_update_id,
            },
        )

        group = read(
            "EKS nodegroup", "eks", "describe_nodegroup",
            {
                "clusterName": cluster,
                "nodegroupName": nodegroup,
            },
        )

        cluster_data = read(
            "EKS cluster", "eks", "describe_cluster",
            {"name": cluster},
        )["cluster"]

        if cluster_data["arn"] != plan.cluster_arn:
            raise PermissionError("CLUSTER_IDENTITY_MISMATCH")

        groups = read(
            "EKS nodegroup inventory",
            "eks", "list_nodegroups",
            {"clusterName": cluster},
            "nodegroups", "nextToken",
        )

        profiles = read(
            "EKS Fargate inventory",
            "eks", "list_fargate_profiles",
            {"clusterName": cluster},
            "fargateProfileNames", "nextToken",
        )

        asg_data = read(
            "ASG target inventory",
            "autoscaling", "describe_auto_scaling_groups",
            {"AutoScalingGroupNames": [asg]},
            "AutoScalingGroups", "NextToken",
        )

        originals = read(
            "EC2 original inventory",
            "ec2", "describe_instances",
            {"InstanceIds": list(plan.original_instance_ids)},
            "Reservations", "NextToken",
        )

        tagged = read(
            "EC2 cluster-tagged inventory",
            "ec2", "describe_instances",
            {"Filters": [{
                "Name": "tag:eks:cluster-name",
                "Values": [cluster],
            }]},
            "Reservations", "NextToken",
        )

        warm = read(
            "ASG Warm Pool",
            "autoscaling", "describe_warm_pool",
            {"AutoScalingGroupName": asg},
            "Instances", "NextToken",
        )

        scheduled = read(
            "ASG scheduled actions",
            "autoscaling", "describe_scheduled_actions",
            {"AutoScalingGroupName": asg},
            "ScheduledUpdateGroupActions", "NextToken",
        )

        policies = read(
            "ASG scaling policies",
            "autoscaling", "describe_policies",
            {"AutoScalingGroupName": asg},
            "ScalingPolicies", "NextToken",
        )

        tagged_states = {}

        for reservation in tagged["Reservations"]:
            for instance in reservation["Instances"]:
                identity = instance["InstanceId"]
                state = instance["State"]["Name"]

                if (
                    type(identity) is not str
                    or not identity
                    or identity in tagged_states
                    or type(state) is not str
                ):
                    raise ValueError("INVALID_TAGGED_INVENTORY")

                tagged_states[identity] = state

        collector.assert_current()

        observed_at = datetime.now(timezone.utc)

        report = {
            "collected_at": observed_at.isoformat(),
            "cluster": cluster,
            "nodegroup": nodegroup,
            "cluster_arn": cluster_data["arn"],
            "nodegroup_arn": group["nodegroup"]["nodegroupArn"],
            "asg_arn": (
                asg_data["AutoScalingGroups"][0]
                ["AutoScalingGroupARN"]
                if len(asg_data["AutoScalingGroups"]) == 1
                else None
            ),
            "nodegroups": groups["nodegroups"],
            "requests": requests,
            "eks_auto_mode_enabled": (
                cluster_data.get("computeConfig", {}).get("enabled")
            ),
            "fargate_profiles": profiles["fargateProfileNames"],
            "warm_pool_count": len(warm["Instances"]),
            "scheduled_action_count": len(
                scheduled["ScheduledUpdateGroupActions"]
            ),
            "scaling_policy_count": len(
                policies["ScalingPolicies"]
            ),
            "cluster_tagged_instances": tagged_states,
        }

        assessment = assess_integrated_fencing_evidence(
            plan=plan,
            observed_at=observed_at,
            expected_update_id=expected_update_id,
            eks_update=update,
            eks_nodegroup=group,
            asg_response=asg_data,
            ec2_response=originals,
            warm_pool_response=warm,
            alternative_report=report,
        )

        collector.assert_current()

    collector.assert_current()

    return {
        "assessment": assessment,
        "report": report,
        "observations": observations,
        "operation_id": plan.operation_id,
        "expected_update_id": expected_update_id,
        "status": "HOLD",
        "persistent_fencing_verified": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
