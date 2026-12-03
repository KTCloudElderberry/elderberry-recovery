import boto3
from botocore.exceptions import ClientError


def _administrator_review_required(error):
    return (
        isinstance(error, ClientError)
        and error.response.get("Error", {}).get("Code")
        in ("AccessDenied", "AccessDeniedException")
    )

from app.services.aws_client_factory import create_aws_read_clients


def observe_compute_fencing(
    *, session=None, historical_ec2_evidence=None,
):
    try:
        with create_aws_read_clients(
            session=session if session is not None else boto3.Session(
                region_name="ap-northeast-2"
            )
        ) as clients:
            discovery = clients.discovery()
            cluster = discovery.cluster()
            groups = discovery.nodegroups()

            if cluster.name != "example-eks-cluster":
                return "UNKNOWN", "Cluster identity mismatch"

            if not groups:
                return "UNKNOWN", "Nodegroup inventory unavailable"

            for group in groups:
                if group.desired_size != 0:
                    return "FAIL", "AWS nodegroup capacity remains active"

                instances = discovery.instances(group)
                if any(i.state != "terminated" for i in instances):
                    return "FAIL", "AWS instances not terminated"

                asgs = discovery.autoscaling_groups(group)
                if not asgs:
                    return "UNKNOWN", "ASG inventory unavailable"

                for asg in asgs:
                    if asg.desired_capacity != 0 or asg.instances:
                        return "FAIL", "AWS ASG capacity remains active"

            from app.services.aws_resource_discovery import paginate

            eks = clients._get("eks")
            autoscaling = clients._get("autoscaling")

            cluster_data = eks.describe_cluster(
                name=cluster.name
            )["cluster"]

            if cluster_data.get("arn") != cluster.arn:
                return "UNKNOWN", "Cluster identity mismatch"

            if cluster_data.get("computeConfig", {}).get("enabled") is not False:
                return "UNKNOWN", "EKS Auto Mode disablement unconfirmed"

            ec2 = clients._get("ec2")

            original_ids = {
                "i-0000000000000000c",
                "i-0000000000000000d",
            }

            original_reservations = paginate(
                ec2.describe_instances,
                "Reservations",
                "NextToken",
                "NextToken",
                InstanceIds=sorted(original_ids),
            )

            original_states = {}

            for reservation in original_reservations:
                for instance in reservation["Instances"]:
                    instance_id = instance["InstanceId"]

                    if instance_id in original_states:
                        return "UNKNOWN", "Duplicate original EC2 identity"

                    original_states[instance_id] = instance["State"]["Name"]

            if not set(original_states).issubset(original_ids):
                return "UNKNOWN", "Unexpected original EC2 identity"

            missing_original_ids = original_ids - set(original_states)

            if any(
                state != "terminated"
                for state in original_states.values()
            ):
                return "FAIL", "Original AWS EC2 instance not terminated"

            reservations = paginate(
                ec2.describe_instances,
                "Reservations",
                "NextToken",
                "NextToken",
                Filters=[
                    {
                        "Name": "tag:eks:cluster-name",
                        "Values": [cluster.name],
                    },
                ],
            )

            for reservation in reservations:
                for instance in reservation["Instances"]:
                    if instance["State"]["Name"] != "terminated":
                        return "FAIL", "Cluster EC2 instance remains active"

            administrator_review = []

            if missing_original_ids:
                administrator_review.append(
                    "OriginalEC2NotReturned"
                )

            try:
                profiles = paginate(
                    eks.list_fargate_profiles,
                    "fargateProfileNames",
                    "nextToken",
                    "nextToken",
                    clusterName=cluster.name,
                )

                if profiles:
                    return "FAIL", "AWS Fargate profiles remain"
            except ClientError as error:
                if not _administrator_review_required(error):
                    raise
                administrator_review.append('FargateProfiles')

            for group in groups:
                for name in group.asg_names:
                    records = paginate(
                        autoscaling.describe_auto_scaling_groups,
                        "AutoScalingGroups",
                        "NextToken",
                        "NextToken",
                        AutoScalingGroupNames=[name],
                    )

                    if len(records) != 1:
                        return "UNKNOWN", "ASG identity unavailable"

                    record = records[0]

                    if record.get("AutoScalingGroupName") != name:
                        return "UNKNOWN", "ASG identity mismatch"

                    if (
                        type(record.get("MinSize")) is not int
                        or type(record.get("DesiredCapacity")) is not int
                        or record["MinSize"] != 0
                        or record["DesiredCapacity"] != 0
                        or record.get("Instances") != []
                    ):
                        return "FAIL", "AWS ASG zero-capacity condition not satisfied"

                    suspended = {
                        item["ProcessName"]
                        for item in record["SuspendedProcesses"]
                    }

                    if "Launch" not in suspended:
                        return "FAIL", "ASG Launch is not suspended"

                    for method, key in (
                        (autoscaling.describe_warm_pool, "Instances"),
                        (autoscaling.describe_scheduled_actions, "ScheduledUpdateGroupActions"),
                        (autoscaling.describe_policies, "ScalingPolicies"),
                    ):
                        try:
                            items = paginate(
                                method,
                                key,
                                "NextToken",
                                "NextToken",
                                AutoScalingGroupName=name,
                            )
                        except ClientError as error:
                            if not _administrator_review_required(error):
                                raise
                            administrator_review.append(key)
                            continue

                        if items:
                            return "FAIL", "Alternative ASG capacity remains"

            if missing_original_ids:
                evidence = historical_ec2_evidence

                if (
                    type(evidence) is dict
                    and evidence.get("authority")
                    == "ADMINISTRATOR_REPORTED_HISTORICAL_OBSERVATION"
                    and evidence.get("record_integrity_verified") is True
                    and evidence.get("independently_verified") is False
                    and evidence.get("current_fencing_verified") is False
                    and evidence.get("execution_authorized") is False
                    and evidence.get("promotion_authorized") is False
                    and evidence.get("instances") == {
                        instance_id: "terminated"
                        for instance_id in original_ids
                    }
                    and evidence.get("evidence_id")
                ):
                    return (
                        "UNKNOWN",
                        "ADMINISTRATOR_HISTORICAL_EC2_EVIDENCE_AVAILABLE;"
                        " CURRENT_AWS_CHECKS_COMPLETED;"
                        " evidence_id=" + evidence["evidence_id"]
                        + "; ADMINISTRATOR_REVIEW_REQUIRED="
                        + ",".join(sorted(set(administrator_review))),
                    )

                if (
                    type(historical_ec2_evidence) is not dict
                    or historical_ec2_evidence.get("authority")
                    != "HISTORICAL_INDIRECT_OBSERVATION"
                    or historical_ec2_evidence.get("independently_verified")
                    is not False
                    or historical_ec2_evidence.get("execution_authorized")
                    is not False
                    or not historical_ec2_evidence.get("evidence_id")
                ):
                    return (
                        "UNKNOWN",
                        "Original EC2 historical termination evidence required; "
                        + ",".join(sorted(missing_original_ids)),
                    )

                return (
                    "UNKNOWN",
                    "HISTORICAL_EC2_EVIDENCE_AVAILABLE;"
                    " CURRENT_AWS_CHECKS_COMPLETED;"
                    " evidence_id="
                    + historical_ec2_evidence["evidence_id"]
                    + (
                        "; ADMINISTRATOR_REVIEW_REQUIRED="
                        + ",".join(sorted(set(administrator_review)))
                        if administrator_review else ""
                    ),
                )

            return (
                "UNKNOWN",
                'AWS_MANAGED_FENCING_CHECKS_COMPLETE; administrator-managed alternative compute isolation and durable evidence required'
                + ('; ADMINISTRATOR_REVIEW_REQUIRED='
                   + ','.join(sorted(set(administrator_review)))
                   if administrator_review else ''),
            )

    except Exception as exc:
        return (
            "UNKNOWN",
            "AWS observation unavailable: " + type(exc).__name__,
        )


def observe_manual_fencing(
    *, session=None, historical_ec2_evidence=None,
):
    import os

    mode = os.environ.get(
        "ELDERBERRY_MANUAL_FENCING_MODE",
        "AWS_COMPUTE",
    )

    if mode == "AWS_COMPUTE":
        return observe_compute_fencing(
            session=session,
            historical_ec2_evidence=historical_ec2_evidence,
        )

    if mode == "CNPG_DATABASE":
        try:
            from app.services.aws_cnpg_fencing_observer import (
                observe_aws_cnpg,
            )
            from app.services.aws_cnpg_fencing_policy import (
                assess_cnpg_fencing,
            )

            from time import monotonic
            from app.services.aws_cnpg_fencing_metrics import (
                observe_fencing_metrics,
            )

            started = monotonic()

            observation = observe_aws_cnpg(session=session)
            assessment = assess_cnpg_fencing(observation)

            if assessment.all_instances_requested is not True:
                return assessment.status, assessment.reason

            metrics = observe_fencing_metrics()
            after = observe_aws_cnpg(session=session)

            if observation != after:
                return "UNKNOWN", "CNPG_OBSERVATION_CHANGED"

            if not 0 <= monotonic() - started <= 30:
                return "UNKNOWN", "CNPG_OBSERVATION_EXPIRED"

            assessment = assess_cnpg_fencing(after, metrics)

            return assessment.status, assessment.reason

        except Exception as error:
            return (
                "UNKNOWN",
                "CNPG_FENCING_OBSERVATION_UNAVAILABLE:"
                + type(error).__name__,
            )

    return "UNKNOWN", "MANUAL_FENCING_MODE_INVALID"
