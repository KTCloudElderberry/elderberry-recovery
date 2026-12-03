
"""Read-only AWS CNPG fencing observations."""

import base64
import tempfile
from pathlib import Path

import boto3
from botocore.signers import RequestSigner
from kubernetes import client


REGION = "ap-northeast-2"
EKS_CLUSTER = "example-eks-cluster"
NAMESPACE = "database"
CNPG_CLUSTER = "coupon-db"
CNPG_UID = "00000000-0000-4000-8000-000000000130"


def observe_aws_cnpg(*, session=None):
    if session is None:
        session = boto3.Session(region_name=REGION)

    eks = session.client("eks", region_name=REGION)
    sts = session.client("sts", region_name=REGION)

    cluster = eks.describe_cluster(
        name=EKS_CLUSTER
    )["cluster"]

    if (
        cluster["name"] != EKS_CLUSTER
        or cluster["status"] != "ACTIVE"
    ):
        raise RuntimeError("AWS EKS identity unavailable")

    signer = RequestSigner(
        sts.meta.service_model.service_id,
        REGION,
        "sts",
        "v4",
        session.get_credentials(),
        session.events,
    )

    url = signer.generate_presigned_url(
        {
            "method": "GET",
            "url": (
                f"https://sts.{REGION}.amazonaws.com/"
                "?Action=GetCallerIdentity&Version=2011-06-15"
            ),
            "body": {},
            "headers": {"x-k8s-aws-id": EKS_CLUSTER},
            "context": {},
        },
        region_name=REGION,
        expires_in=60,
        operation_name="",
    )

    token = "k8s-aws-v1." + (
        base64.urlsafe_b64encode(url.encode())
        .decode()
        .rstrip("=")
    )

    with tempfile.TemporaryDirectory() as tmp:
        ca = Path(tmp) / "eks-ca.crt"
        ca.write_bytes(base64.b64decode(
            cluster["certificateAuthority"]["data"]
        ))

        cfg = client.Configuration()
        cfg.host = cluster["endpoint"]
        cfg.ssl_ca_cert = str(ca)
        cfg.verify_ssl = True
        cfg.api_key["authorization"] = token
        cfg.api_key_prefix["authorization"] = "Bearer"

        with client.ApiClient(cfg) as api:
            custom = client.CustomObjectsApi(api)
            core = client.CoreV1Api(api)

            def read_cluster():
                return custom.get_namespaced_custom_object(
                    group="postgresql.cnpg.io",
                    version="v1",
                    namespace=NAMESPACE,
                    plural="clusters",
                    name=CNPG_CLUSTER,
                    _request_timeout=5,
                )

            db = read_cluster()
            meta = db["metadata"]

            if (
                meta["name"] != CNPG_CLUSTER
                or meta["namespace"] != NAMESPACE
                or meta["uid"] != CNPG_UID
                or meta.get("deletionTimestamp")
            ):
                raise RuntimeError("AWS CNPG identity mismatch")

            pods = core.list_namespaced_pod(
                namespace=NAMESPACE,
                label_selector=f"cnpg.io/cluster={CNPG_CLUSTER}",
                _request_timeout=5,
            )

            after = read_cluster()

            if (
                after["metadata"]["uid"] != CNPG_UID
                or after["metadata"]["resourceVersion"]
                != meta["resourceVersion"]
            ):
                raise RuntimeError("AWS CNPG observation changed")

            status = db.get("status", {})
            annotations = meta.get("annotations", {})

            return {
                "cluster": CNPG_CLUSTER,
                "uid": CNPG_UID,
                "generation": meta.get("generation"),
                "resource_version": meta["resourceVersion"],
                "instances": db["spec"].get("instances"),
                "instance_names": status.get("instanceNames"),
                "operator_commit": status.get(
                    "cloudNativePGCommitHash"
                ),
                "current_primary": status.get("currentPrimary"),
                "target_primary": status.get("targetPrimary"),
                "phase": status.get("phase"),
                "ready_instances": status.get("readyInstances"),
                "instances_status": status.get("instancesStatus"),
                "fenced_instances": annotations.get(
                    "cnpg.io/fencedInstances"
                ),
                "hibernation": annotations.get(
                    "cnpg.io/hibernation"
                ),
                "pods": [
                    {
                        "name": pod.metadata.name,
                        "uid": pod.metadata.uid,
                        "ip": pod.status.pod_ip,
                        "created_at": (
                            pod.metadata.creation_timestamp.timestamp()
                            if pod.metadata.creation_timestamp
                            else None
                        ),
                        "phase": pod.status.phase,
                        "deleting": bool(
                            pod.metadata.deletion_timestamp
                        ),
                        "owners": [
                            {
                                "kind": owner.kind,
                                "uid": owner.uid,
                            }
                            for owner in (
                                pod.metadata.owner_references or []
                            )
                        ],
                        "containers": [
                            {
                                "name": c.name,
                                "ready": c.ready,
                                "running": (
                                    c.state is not None
                                    and c.state.running is not None
                                ),
                                "image": c.image,
                            }
                            for c in (
                                pod.status.container_statuses or []
                            )
                        ],
                    }
                    for pod in pods.items
                ],
                "persistent_fencing_verified": False,
                "promotion_authorized": False,
                "execution_authorized": False,
            }
