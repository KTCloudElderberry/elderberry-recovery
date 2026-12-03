from copy import deepcopy

import pytest

from app.services.postgres_primary_identity import (
    CLUSTER_UID,
    extract_primary_identity,
    validate_sql_identity,
    assert_identity_stable,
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
            "uid": "synthetic-pod-uid",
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


def extract(objects):
    cluster, pod = objects

    return extract_primary_identity(
        cluster=cluster,
        pod=pod,
    )


def test_primary_identity(objects):
    result = extract(objects)

    assert result["server_address"] == "192.0.2.10"
    assert result["server_port"] == 5432
    assert result["cluster_uid"] == CLUSTER_UID


def test_replica_blocked(objects):
    objects[0]["spec"]["replica"]["enabled"] = True

    with pytest.raises(PermissionError):
        extract(objects)


def test_primary_transition_blocked(objects):
    objects[0]["status"]["targetPrimary"] = "other"

    with pytest.raises(PermissionError):
        extract(objects)


def test_wrong_pod_owner_blocked(objects):
    objects[1]["metadata"]["ownerReferences"][0]["uid"] = "other"

    with pytest.raises(PermissionError):
        extract(objects)


def test_unready_pod_blocked(objects):
    objects[1]["status"]["conditions"][0]["status"] = "False"

    with pytest.raises(PermissionError):
        extract(objects)


def test_replaced_pod_detected(objects):
    before = extract(objects)

    changed = deepcopy(objects)

    changed[1]["metadata"]["uid"] = "replacement"

    after = extract(changed)

    with pytest.raises(PermissionError):
        assert_identity_stable(
            before=before,
            after=after,
        )


def test_sql_identity(objects):
    assert validate_sql_identity(
        primary=extract(objects),
        row=(
            "coupon",
            False,
            "on",
            "192.0.2.10",
            5432,
            "monitor",
            "123456789",
        ),
        expected_user="monitor",
        expected_system_identifier="123456789",
    )


@pytest.mark.parametrize(
    "index,value",
    [
        (0, "other"),
        (1, True),
        (2, "off"),
        (3, "192.0.2.11"),
        (4, 30432),
        (5, "other"),
        (6, "987654321"),
    ],
)
def test_wrong_sql_identity_blocked(
    objects,
    index,
    value,
):
    row = [
        "coupon",
        False,
        "on",
        "192.0.2.10",
        5432,
        "monitor",
        "123456789",
    ]

    row[index] = value

    with pytest.raises(PermissionError):
        validate_sql_identity(
            primary=extract(objects),
            row=tuple(row),
            expected_user="monitor",
            expected_system_identifier="123456789",
        )


def test_missing_trusted_system_id_blocked(objects):
    with pytest.raises(PermissionError):
        validate_sql_identity(
            primary=extract(objects),
            row=None,
            expected_user="monitor",
            expected_system_identifier="",
        )
