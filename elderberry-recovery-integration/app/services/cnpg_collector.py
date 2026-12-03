from kubernetes.client.exceptions import ApiException
from urllib3.exceptions import HTTPError


def collect_cnpg_cluster_health(
    custom_objects_api,
    namespace: str,
    cluster_name: str,
    timeout_seconds: int = 5,
) -> bool | None:
    """Read CloudNativePG cluster health without modifying resources."""

    if not namespace or not namespace.strip():
        raise ValueError("Namespace must not be empty")

    if not cluster_name or not cluster_name.strip():
        raise ValueError("Cluster name must not be empty")

    if timeout_seconds <= 0:
        raise ValueError("Timeout must be positive")

    try:
        cluster = custom_objects_api.get_namespaced_custom_object(
            group="postgresql.cnpg.io",
            version="v1",
            namespace=namespace,
            plural="clusters",
            name=cluster_name,
            _request_timeout=timeout_seconds,
        )
    except (ApiException, HTTPError, TimeoutError, OSError):
        return None

    if not isinstance(cluster, dict):
        return None

    spec = cluster.get("spec")
    status = cluster.get("status")

    if not isinstance(spec, dict) or not isinstance(status, dict):
        return None

    desired = spec.get("instances")
    ready = status.get("readyInstances")
    phase = status.get("phase")

    if (
        type(desired) is not int
        or type(ready) is not int
        or desired <= 0
        or ready < 0
    ):
        return None

    if ready < desired:
        return False

    if ready > desired:
        return None

    if not isinstance(phase, str) or not phase:
        return None

    if phase != "Cluster in healthy state":
        return False

    return True
