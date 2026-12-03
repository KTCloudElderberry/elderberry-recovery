"""Construct CNPG promotion patch data only.

This module does not dispatch Kubernetes requests.
Patch construction is not execution authorization.
"""

from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
import json

from app.models.cnpg_promotion import CNPGPromotionRequest


CLUSTER_ID = "example-cluster-id"
NAMESPACE = "database"
CLUSTER_NAME = "example-db-onprem"
MAX_REQUEST_AGE = timedelta(seconds=30)


@dataclass(frozen=True)
class CNPGPromotionPatch:
    operation_id: str
    cluster_uid: str
    resource_version: str
    body_json: str

    @property
    def dispatch_authorized(self):
        return False

    @property
    def retry_allowed(self):
        return False

    @property
    def next_stage_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False

    def body(self):
        return json.loads(self.body_json)


def build_cnpg_promotion_patch(
    *,
    request: CNPGPromotionRequest,
    cluster: dict,
) -> CNPGPromotionPatch:

    if type(request) is not CNPGPromotionRequest:
        raise ValueError("Invalid promotion request")

    request = CNPGPromotionRequest.model_validate(
        request.model_dump()
    )

    now = datetime.now(timezone.utc)

    if not (
        timedelta(0)
        <= now - request.requested_at
        <= MAX_REQUEST_AGE
    ):
        raise ValueError("Invalid request age")

    if (
        request.kubernetes_cluster_id != CLUSTER_ID
        or request.namespace != NAMESPACE
        or request.cluster_name != CLUSTER_NAME
    ):
        raise ValueError("Unexpected promotion target")

    if type(cluster) is not dict:
        raise ValueError("Invalid cluster observation")

    if (
        cluster.get("apiVersion")
        != "postgresql.cnpg.io/v1"
        or cluster.get("kind") != "Cluster"
    ):
        raise ValueError("Unexpected resource type")

    metadata = cluster.get("metadata")
    spec = cluster.get("spec")
    status = cluster.get("status")

    if any(
        type(item) is not dict
        for item in (metadata, spec, status)
    ):
        raise ValueError("Incomplete cluster observation")

    if (
        metadata.get("namespace") != NAMESPACE
        or metadata.get("name") != CLUSTER_NAME
        or metadata.get("uid") != request.cluster_uid
        or metadata.get("deletionTimestamp") is not None
    ):
        raise ValueError("Cluster identity mismatch")

    resource_version = metadata.get("resourceVersion")

    if (
        type(resource_version) is not str
        or not resource_version
        or len(resource_version) > 128
        or resource_version != resource_version.strip()
        or any(c.isspace() for c in resource_version)
    ):
        raise ValueError("Invalid resource version")

    replica = spec.get("replica")

    if (
        type(replica) is not dict
        or replica.get("enabled") is not True
    ):
        raise ValueError("Replica mode not confirmed")

    desired = spec.get("instances")
    ready = status.get("readyInstances")

    if (
        type(desired) is not int
        or type(ready) is not int
        or desired <= 0
        or desired != ready
        or status.get("phase")
        != "Cluster in healthy state"
    ):
        raise ValueError("Cluster health not confirmed")

    conditions = status.get("conditions")

    if type(conditions) is not list:
        raise ValueError("Cluster conditions unavailable")

    if any(type(item) is not dict for item in conditions):
        raise ValueError("Invalid cluster conditions")

    ready_conditions = [
        item for item in conditions
        if item.get("type") == "Ready"
    ]

    if (
        len(ready_conditions) != 1
        or ready_conditions[0].get("status") != "True"
    ):
        raise ValueError("Cluster readiness not confirmed")

    body = {
        "metadata": {
            "uid": request.cluster_uid,
            "resourceVersion": resource_version,
        },
        "spec": {
            "replica": {
                "enabled": False,
            },
        },
    }

    return CNPGPromotionPatch(
        operation_id=request.operation_id,
        cluster_uid=request.cluster_uid,
        resource_version=resource_version,
        body_json=json.dumps(
            body,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ),
    )
