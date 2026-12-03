from copy import deepcopy

import pytest

from app.services.postgres_live_identity import (
    _collect_primary_identity,
)

from app.services.postgres_primary_identity import (
    CLUSTER_UID,
)


@pytest.fixture
def objects():
    cluster = {
        "metadata": {
            "namespace": "database",
            "name": "example-db-onprem",
            "uid": CLUSTER_UID,
            "resourceVersion": "100",
            "generation": 5,
        },
        "spec": {
            "instances": 1,
            "replica": {"enabled": False},
        },
        "status": {
            "readyInstances": 1,
            "phase": "Cluster in healthy state",
            "currentPrimary": "example-db-onprem-1",
            "targetPrimary": "example-db-onprem-1",
            "conditions": [
                {"type": "Ready", "status": "True"}
            ],
        },
    }

    pod = {
        "metadata": {
            "namespace": "database",
            "name": "example-db-onprem-1",
            "uid": "synthetic-pod",
            "ownerReferences": [
                {
                    "kind": "Cluster",
                    "apiVersion": "postgresql.cnpg.io/v1",
                    "name": "example-db-onprem",
                    "uid": CLUSTER_UID,
                    "controller": True,
                }
            ],
        },
        "status": {
            "phase": "Running",
            "podIP": "192.0.2.10",
            "conditions": [
                {"type": "Ready", "status": "True"}
            ],
        },
    }

    return cluster, pod


def test_stable_primary_observation(objects):
    cluster, pod = objects

    calls = []

    def read_cluster():
        calls.append("cluster")
        return deepcopy(cluster)

    def read_pod(name):
        assert name == "example-db-onprem-1"

        calls.append("pod")
        return deepcopy(pod)

    result = _collect_primary_identity(
        read_cluster=read_cluster,
        read_pod=read_pod,
    )

    assert calls == [
        "cluster",
        "pod",
        "pod",
        "cluster",
    ]

    assert result["server_address"] == "192.0.2.10"
    assert result["server_port"] == 5432
    assert result["write_authorized"] is False
    assert result["next_stage_authorized"] is False
    assert result["postgres_sql_identity_verified"] is False


def test_replica_blocks_pod_collection(objects):
    cluster, pod = objects

    cluster["spec"]["replica"]["enabled"] = True

    def forbidden(name):
        pytest.fail("Unexpected Pod GET")

    with pytest.raises(PermissionError):
        _collect_primary_identity(
            read_cluster=lambda: cluster,
            read_pod=forbidden,
        )


def test_pod_replacement_blocks(objects):
    cluster, pod = objects

    replacement = deepcopy(pod)
    replacement["metadata"]["uid"] = "replacement"

    responses = iter([pod, replacement])

    with pytest.raises(PermissionError):
        _collect_primary_identity(
            read_cluster=lambda: cluster,
            read_pod=lambda name: next(responses),
        )


def test_cluster_change_blocks(objects):
    cluster, pod = objects

    changed = deepcopy(cluster)
    changed["metadata"]["generation"] = 6

    responses = iter([cluster, changed])

    with pytest.raises(PermissionError):
        _collect_primary_identity(
            read_cluster=lambda: next(responses),
            read_pod=lambda name: pod,
        )


def test_spec_change_blocks(objects):
    cluster, pod = objects

    changed = deepcopy(cluster)
    changed["spec"]["unexpected"] = True

    responses = iter([cluster, changed])

    with pytest.raises(PermissionError):
        _collect_primary_identity(
            read_cluster=lambda: next(responses),
            read_pod=lambda name: pod,
        )


def test_observation_timeout(objects, monkeypatch):
    cluster, pod = objects

    times = iter([0, 31])

    monkeypatch.setattr(
        "app.services.postgres_live_identity.monotonic",
        lambda: next(times),
    )

    with pytest.raises(TimeoutError):
        _collect_primary_identity(
            read_cluster=lambda: cluster,
            read_pod=lambda name: pod,
        )
