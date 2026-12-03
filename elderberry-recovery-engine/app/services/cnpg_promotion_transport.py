"""CNPG promotion transport contract.

Only synthetic Kubernetes responses are supported.
No live Kubernetes mutation authority is granted.
"""

from dataclasses import dataclass
from copy import deepcopy


@dataclass(frozen=True)
class CNPGTransportReceipt:
    reason: str
    accepted: bool = False
    reconcile_required: bool = False
    resource_version: str | None = None

    @property
    def promotion_authorized(self):
        return False

    @property
    def retry_authorized(self):
        return False

    @property
    def next_stage_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


def _identifier(value):
    return (
        type(value) is str
        and bool(value)
        and value == value.strip()
        and len(value) <= 253
    )


def _validate_cluster(
    cluster,
    *,
    uid,
    resource_version,
    replica_enabled,
):
    if type(cluster) is not dict:
        raise ValueError("Invalid cluster response")

    metadata = cluster.get("metadata")
    spec = cluster.get("spec")

    if type(metadata) is not dict:
        raise ValueError("Invalid metadata")

    if type(spec) is not dict:
        raise ValueError("Invalid specification")

    replica = spec.get("replica")

    if type(replica) is not dict:
        raise ValueError("Invalid replica configuration")

    if metadata.get("namespace") != "database":
        raise ValueError("Namespace mismatch")

    if metadata.get("name") != "example-db-onprem":
        raise ValueError("Cluster name mismatch")

    if metadata.get("uid") != uid:
        raise ValueError("Cluster UID mismatch")

    if metadata.get("deletionTimestamp") is not None:
        raise ValueError("Cluster is being deleted")

    observed_version = metadata.get("resourceVersion")

    if not _identifier(observed_version):
        raise ValueError("Invalid resource version")

    if (
        resource_version is not None
        and observed_version != resource_version
    ):
        raise ValueError("Resource version mismatch")

    if replica.get("enabled") is not replica_enabled:
        raise ValueError("Replica state mismatch")

    return observed_version


def build_transport_parameters(
    *,
    cluster,
    expected_uid,
    expected_resource_version,
):
    if not _identifier(expected_uid):
        raise ValueError("Invalid expected UID")

    if not _identifier(expected_resource_version):
        raise ValueError("Invalid expected resource version")

    _validate_cluster(
        cluster,
        uid=expected_uid,
        resource_version=expected_resource_version,
        replica_enabled=True,
    )

    spec = cluster["spec"]
    status = cluster.get("status")

    if type(status) is not dict:
        raise ValueError("Cluster status unavailable")

    if (
        type(spec.get("instances")) is not int
        or spec["instances"] != 1
        or type(status.get("readyInstances")) is not int
        or status["readyInstances"] != 1
        or status.get("phase") != "Cluster in healthy state"
    ):
        raise ValueError("Cluster is not ready")

    return {
        "group": "postgresql.cnpg.io",
        "version": "v1",
        "namespace": "database",
        "plural": "clusters",
        "name": "example-db-onprem",
        "body": [
            {
                "op": "test",
                "path": "/metadata/uid",
                "value": expected_uid,
            },
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": expected_resource_version,
            },
            {
                "op": "test",
                "path": "/spec/replica/enabled",
                "value": True,
            },
            {
                "op": "replace",
                "path": "/spec/replica/enabled",
                "value": False,
            },
        ],
        "_request_timeout": (5, 10),
    }


def assess_transport_response(
    *,
    response,
    expected_uid,
    previous_resource_version,
):
    try:
        if not _identifier(expected_uid):
            raise ValueError("Invalid UID")

        if not _identifier(previous_resource_version):
            raise ValueError("Invalid previous version")

        version = _validate_cluster(
            response,
            uid=expected_uid,
            resource_version=None,
            replica_enabled=False,
        )

        if version == previous_resource_version:
            raise ValueError("Resource version unchanged")

    except (ValueError, TypeError, KeyError):
        return CNPGTransportReceipt(
            reason="CNPG_RESPONSE_RECONCILIATION_REQUIRED",
            reconcile_required=True,
        )

    return CNPGTransportReceipt(
        reason="CNPG_PATCH_ACCEPTED_NOT_VERIFIED",
        accepted=True,
        resource_version=version,
    )


class SyntheticCNPGTransport:
    """In-memory transport; cannot contact Kubernetes."""

    def __init__(self, cluster):
        self._cluster = deepcopy(cluster)
        self._submitted = False
        self._calls = 0

    @property
    def calls(self):
        return self._calls

    def submit(
        self,
        *,
        expected_uid,
        expected_resource_version,
    ):
        if self._submitted:
            raise RuntimeError("Duplicate submission blocked")

        parameters = build_transport_parameters(
            cluster=self._cluster,
            expected_uid=expected_uid,
            expected_resource_version=expected_resource_version,
        )

        self._submitted = True
        self._calls += 1

        response = deepcopy(self._cluster)

        response["spec"]["replica"]["enabled"] = False

        response["metadata"]["resourceVersion"] = (
            expected_resource_version + "-synthetic"
        )

        self._cluster = deepcopy(response)

        receipt = assess_transport_response(
            response=response,
            expected_uid=expected_uid,
            previous_resource_version=expected_resource_version,
        )

        return parameters, receipt
