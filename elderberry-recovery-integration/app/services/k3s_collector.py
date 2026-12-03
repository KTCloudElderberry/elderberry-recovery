from kubernetes.client.exceptions import ApiException
from urllib3.exceptions import HTTPError


def collect_k3s_node_readiness(
    core_v1_api,
    timeout_seconds: int = 5,
) -> bool | None:
    """Read Kubernetes node readiness without modifying resources."""

    if timeout_seconds <= 0:
        raise ValueError("Timeout must be positive")

    try:
        response = core_v1_api.list_node(
            _request_timeout=timeout_seconds,
        )
    except (ApiException, HTTPError, TimeoutError, OSError):
        return None

    nodes = getattr(response, "items", None)

    if nodes is None:
        return None

    if not nodes:
        return False

    has_unknown = False
    has_not_ready = False

    for node in nodes:
        status = getattr(node, "status", None)
        conditions = getattr(status, "conditions", None)

        if conditions is None:
            has_unknown = True
            continue

        ready_conditions = [
            condition
            for condition in conditions
            if getattr(condition, "type", None) == "Ready"
        ]

        if len(ready_conditions) != 1:
            has_unknown = True
            continue

        ready_status = getattr(ready_conditions[0], "status", None)

        if ready_status == "False":
            has_not_ready = True
        elif ready_status != "True":
            has_unknown = True

    if has_not_ready:
        return False

    if has_unknown:
        return None

    return True
