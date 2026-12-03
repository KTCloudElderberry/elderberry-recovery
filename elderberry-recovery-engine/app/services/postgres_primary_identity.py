"""Read-only CNPG and PostgreSQL identity binding."""

from ipaddress import ip_address


NAMESPACE = "database"
CLUSTER_NAME = "example-db-onprem"
CLUSTER_UID = "00000000-0000-4000-8000-000000000001"
DATABASE = "coupon"
POSTGRES_PORT = 5432


def extract_primary_identity(*, cluster, pod):
    if type(cluster) is not dict:
        raise TypeError("Invalid CNPG cluster")

    if type(pod) is not dict:
        raise TypeError("Invalid primary pod")

    metadata = cluster["metadata"]
    spec = cluster["spec"]
    status = cluster["status"]

    if (
        metadata.get("namespace") != NAMESPACE
        or metadata.get("name") != CLUSTER_NAME
        or metadata.get("uid") != CLUSTER_UID
        or metadata.get("deletionTimestamp") is not None
        or spec.get("replica", {}).get("enabled") is not False
        or type(spec.get("instances")) is not int
        or spec["instances"] != 1
        or type(status.get("readyInstances")) is not int
        or status["readyInstances"] != 1
        or status.get("phase") != "Cluster in healthy state"
    ):
        raise PermissionError("CNPG primary state mismatch")

    primary = status.get("currentPrimary")

    if (
        type(primary) is not str
        or not primary
        or status.get("targetPrimary") != primary
    ):
        raise PermissionError("CNPG primary identity unavailable")

    ready = [
        condition
        for condition in status.get("conditions", [])
        if condition.get("type") == "Ready"
    ]

    if len(ready) != 1 or ready[0].get("status") != "True":
        raise PermissionError("CNPG cluster not ready")

    pod_metadata = pod["metadata"]
    pod_status = pod["status"]

    if (
        pod_metadata.get("namespace") != NAMESPACE
        or pod_metadata.get("name") != primary
        or pod_metadata.get("deletionTimestamp") is not None
        or pod_status.get("phase") != "Running"
    ):
        raise PermissionError("Primary pod mismatch")

    owners = [
        owner
        for owner in pod_metadata.get("ownerReferences", [])
        if (
            owner.get("kind") == "Cluster"
            and owner.get("apiVersion") == "postgresql.cnpg.io/v1"
            and owner.get("name") == CLUSTER_NAME
            and owner.get("uid") == CLUSTER_UID
            and owner.get("controller") is True
        )
    ]

    if len(owners) != 1:
        raise PermissionError("Primary pod ownership mismatch")

    ready = [
        condition
        for condition in pod_status.get("conditions", [])
        if condition.get("type") == "Ready"
    ]

    if len(ready) != 1 or ready[0].get("status") != "True":
        raise PermissionError("Primary pod not ready")

    address = ip_address(pod_status["podIP"])

    if address.is_unspecified or address.is_loopback:
        raise PermissionError("Invalid primary pod address")

    pod_uid = pod_metadata.get("uid")
    resource_version = metadata.get("resourceVersion")
    generation = metadata.get("generation")

    if (
        type(pod_uid) is not str
        or not pod_uid
        or type(resource_version) is not str
        or not resource_version
        or type(generation) is not int
        or generation < 1
    ):
        raise PermissionError("Primary identity incomplete")

    return {
        "cluster_uid": CLUSTER_UID,
        "primary_instance": primary,
        "pod_uid": pod_uid,
        "server_address": str(address),
        "server_port": POSTGRES_PORT,
        "generation": generation,
        "resource_version": resource_version,
    }


def validate_sql_identity(
    *,
    primary,
    row,
    expected_user,
    expected_system_identifier,
    read_only=True,
):
    if type(read_only) is not bool:
        raise TypeError("Invalid transaction mode")

    if (
        type(expected_user) is not str
        or not expected_user
        or type(expected_system_identifier) is not str
        or not expected_system_identifier.isdecimal()
        or int(expected_system_identifier) <= 0
    ):
        raise PermissionError("Trusted DB identity required")

    if type(row) is not tuple or len(row) != 7:
        raise RuntimeError("SQL identity unavailable")

    database, recovery, mode, address, port, user, system_id = row

    if (
        database != DATABASE
        or recovery is not False
        or mode != ("on" if read_only else "off")
        or ip_address(address)
            != ip_address(primary["server_address"])
        or type(port) is not int
        or port != primary["server_port"]
        or user != expected_user
        or system_id != expected_system_identifier
    ):
        raise PermissionError("PostgreSQL identity mismatch")

    return True


def assert_identity_stable(*, before, after):
    if before != after:
        raise PermissionError("Primary identity changed")

    return True
