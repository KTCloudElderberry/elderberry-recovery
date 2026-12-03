
import json
import argparse
import sys
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.validate import validate_parameters

parser = argparse.ArgumentParser()
parser.add_argument("--execute", action="store_true")
args = parser.parse_args()

root = Path(__file__).resolve().parent.parent
runtime = root / "runtime/aws-preflight.lbFUOLjW"

baseline = json.loads(
    (runtime / "aws-baseline.json").read_text()
)

plan = json.loads(
    (runtime / "aws-restoration-plan.json").read_text()
)

original = {
    "minSize": 0,
    "maxSize": 2,
    "desiredSize": 2,
}

fenced = {
    "minSize": 0,
    "maxSize": 2,
    "desiredSize": 0,
}

assert baseline["region"] == "ap-northeast-2"
assert baseline["cluster_name"] == "example-eks-cluster"
assert baseline["nodegroup_name"] == (
    "example-eks-nodegroup"
)
assert baseline["original_scaling"] == original
assert plan["region"] == baseline["region"]
assert plan["nodegroup_arn"] == baseline["nodegroup_arn"]
assert plan["execution_authorized"] is False
assert plan["promotion_authorized"] is False

params = plan["parameters"]

assert params["clusterName"] == baseline["cluster_name"]
assert params["nodegroupName"] == baseline["nodegroup_name"]
assert params["scalingConfig"] == original

session = boto3.Session(
    region_name="ap-northeast-2"
)

config = Config(
    connect_timeout=5,
    read_timeout=10,
    retries={"total_max_attempts": 1},
    proxies={},
)

sts = session.client("sts", config=config, verify=True)
eks = session.client("eks", config=config, verify=True)

try:
    identity = sts.get_caller_identity()

    assert identity["Account"] == (
        baseline["nodegroup_arn"].split(":")[4]
    )

    assert identity["Arn"].endswith(
        ":user/elderberry-recovery-engine"
    )

    cluster = eks.describe_cluster(
        name=params["clusterName"]
    )["cluster"]

    assert cluster["arn"] == baseline["cluster_arn"]
    assert cluster["status"] == "ACTIVE"

    nodegroup = eks.describe_nodegroup(
        clusterName=params["clusterName"],
        nodegroupName=params["nodegroupName"],
    )["nodegroup"]

    assert nodegroup["nodegroupArn"] == (
        baseline["nodegroup_arn"]
    )

    assert nodegroup["status"] == "ACTIVE"

    current = nodegroup["scalingConfig"]

    assert current in (original, fenced)

    shape = eks.meta.service_model.operation_model(
        "UpdateNodegroupConfig"
    ).input_shape

    validate_parameters(params, shape)

    print("PASS: AWS identity")
    print("PASS: Cluster identity")
    print("PASS: Nodegroup identity")
    print("PASS: Restoration parameters")
    print("Current scaling:", current)
    print("Restoration scaling:", original)

    if current == original:
        print("Decision: ALREADY_RESTORED")
    else:
        print("Decision: RESTORATION_CANDIDATE")

        if args.execute:
            import os
            import time
            from uuid import uuid4

            if not sys.stdin.isatty():
                raise RuntimeError("Interactive operator required")

            confirmation = input(
                "Type RESTORE-ELDERBERRY-2 to proceed: "
            )

            if confirmation != "RESTORE-ELDERBERRY-2":
                raise RuntimeError("Restoration not confirmed")

            latest = eks.describe_nodegroup(
                clusterName=params["clusterName"],
                nodegroupName=params["nodegroupName"],
            )["nodegroup"]

            if (
                latest["nodegroupArn"] != baseline["nodegroup_arn"]
                or latest["status"] != "ACTIVE"
                or latest["scalingConfig"] != fenced
            ):
                raise RuntimeError("Restoration context changed")

            request = dict(params)
            request["clientRequestToken"] = str(uuid4())

            record = runtime / (
                "restore-" + request["clientRequestToken"] + ".jsonl"
            )

            def persist(data):
                with record.open("a") as output:
                    output.write(json.dumps(data) + "\\n")
                    output.flush()
                    os.fsync(output.fileno())

            persist({
                "state": "SUBMISSION_STARTED",
                "parameters": request,
            })

            try:
                response = eks.update_nodegroup_config(**request)
                update_id = response["update"]["id"]

                persist({
                    "state": "RECEIPT_RECORDED",
                    "update_id": update_id,
                })

                print("Restoration update ID:", update_id)

                deadline = time.monotonic() + 900

                while time.monotonic() < deadline:
                    update = eks.describe_update(
                        name=request["clusterName"],
                        nodegroupName=request["nodegroupName"],
                        updateId=update_id,
                    )["update"]

                    status = update["status"]
                    print("Restoration update status:", status)

                    if status == "Successful":
                        break

                    if status in ("Failed", "Cancelled"):
                        raise RuntimeError("Restoration update failed")

                    time.sleep(10)
                else:
                    raise RuntimeError("Restoration polling timeout")

                restored = eks.describe_nodegroup(
                    clusterName=request["clusterName"],
                    nodegroupName=request["nodegroupName"],
                )["nodegroup"]

                if (
                    restored["nodegroupArn"] != baseline["nodegroup_arn"]
                    or restored["status"] != "ACTIVE"
                    or restored["scalingConfig"] != original
                ):
                    raise RuntimeError("Restoration readback mismatch")

                persist({"state": "SCALING_RESTORED"})

                print("PASS: Original scaling restored")
                print("Node and application health: SEPARATE CHECK REQUIRED")

            except BaseException:
                persist({"state": "RECONCILIATION_REQUIRED"})
                print("BLOCKED: Manual reconciliation required")
                print("Do not blindly retry restoration")
                raise

        else:
            print("Execution disabled: preflight only")

finally:
    sts.close()
    eks.close()

if not args.execute or current == original:
    print("Actual AWS mutation: NONE")
