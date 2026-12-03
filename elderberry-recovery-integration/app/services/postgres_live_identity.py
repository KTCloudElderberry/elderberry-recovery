"""Read-only live CNPG primary identity collection."""

from time import monotonic

from app.services.cnpg_live_transport import (
    CNPGLiveTransport,
)

from app.services.postgres_primary_identity import (
    NAMESPACE,
    CLUSTER_UID,
    extract_primary_identity,
    assert_identity_stable,
)


def _collect_primary_identity(
    *,
    read_cluster,
    read_pod,
):
    started = monotonic()

    before = read_cluster()

    if (
        before["metadata"].get("uid") != CLUSTER_UID
        or before["spec"].get(
            "replica", {}
        ).get("enabled") is not False
    ):
        raise PermissionError(
            "CNPG promotion not established"
        )

    primary = before["status"].get("currentPrimary")

    if (
        type(primary) is not str
        or not primary
        or len(primary) > 253
        or not all(
            character in
            "abcdefghijklmnopqrstuvwxyz0123456789-."
            for character in primary
        )
    ):
        raise PermissionError(
            "Invalid primary instance"
        )

    first_pod = read_pod(primary)

    first = extract_primary_identity(
        cluster=before,
        pod=first_pod,
    )

    second_pod = read_pod(primary)

    after = read_cluster()

    second = extract_primary_identity(
        cluster=after,
        pod=second_pod,
    )

    assert_identity_stable(
        before=first,
        after=second,
    )

    if before["spec"] != after["spec"]:
        raise PermissionError(
            "CNPG specification changed"
        )

    if monotonic() - started > 30:
        raise TimeoutError(
            "Primary identity observation expired"
        )

    return {
        **second,
        "postgres_sql_identity_verified": False,
        "write_authorized": False,
        "next_stage_authorized": False,
    }


def observe_live_primary_identity():
    """Collect Kubernetes identity using GET requests only."""

    from kubernetes import client

    transport = CNPGLiveTransport()

    try:
        api_client = transport._api

        if (
            api_client.configuration.verify_ssl is not True
            or api_client.configuration.host
                != "https://192.0.2.40:6443"
        ):
            raise PermissionError(
                "Unexpected Kubernetes API context"
            )

        pods = client.CoreV1Api(api_client)

        def read_pod(name):
            pod = pods.read_namespaced_pod(
                name=name,
                namespace=NAMESPACE,
                _request_timeout=(5, 10),
            )

            result = api_client.sanitize_for_serialization(
                pod
            )

            if type(result) is not dict:
                raise RuntimeError(
                    "Invalid Kubernetes pod response"
                )

            return result

        return _collect_primary_identity(
            read_cluster=transport.read_cluster,
            read_pod=read_pod,
        )

    finally:
        transport.close()
