from copy import deepcopy

import pytest

from app.services.cnpg_promotion_transport import (
    SyntheticCNPGTransport,
    build_transport_parameters,
    assess_transport_response,
)


@pytest.fixture
def cluster():
    return {
        "metadata": {
            "namespace": "database",
            "name": "example-db-onprem",
            "uid": "test-cluster-uid",
            "resourceVersion": "100",
        },
        "spec": {
            "instances": 1,
            "replica": {"enabled": True},
        },
        "status": {
            "readyInstances": 1,
            "phase": "Cluster in healthy state",
        },
    }


def parameters(cluster):
    return build_transport_parameters(
        cluster=cluster,
        expected_uid="test-cluster-uid",
        expected_resource_version="100",
    )


def assert_no_authority(receipt):
    assert not receipt.promotion_authorized
    assert not receipt.retry_authorized
    assert not receipt.next_stage_authorized
    assert not receipt.lock_release_authorized


def test_patch_contract(cluster):
    original = deepcopy(cluster)
    result = parameters(cluster)

    assert result["namespace"] == "database"
    assert result["name"] == "example-db-onprem"
    assert result["group"] == "postgresql.cnpg.io"
    assert result["version"] == "v1"
    assert result["plural"] == "clusters"

    assert result["body"] == [
        {
            "op": "test",
            "path": "/metadata/uid",
            "value": "test-cluster-uid",
        },
        {
            "op": "test",
            "path": "/metadata/resourceVersion",
            "value": "100",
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
    ]

    assert result["_request_timeout"] == (5, 10)
    assert cluster == original


@pytest.mark.parametrize(
    "section,key,value",
    [
        ("metadata", "uid", "wrong"),
        ("metadata", "resourceVersion", "101"),
        ("metadata", "namespace", "default"),
        ("metadata", "name", "wrong"),
        ("metadata", "deletionTimestamp", "now"),
        ("spec", "instances", 2),
        ("spec", "instances", True),
        ("spec", "replica", {"enabled": False}),
        ("spec", "replica", {"enabled": 1}),
        ("status", "readyInstances", 0),
        ("status", "readyInstances", True),
        ("status", "phase", "Unhealthy"),
    ],
)
def test_invalid_context(cluster, section, key, value):
    cluster[section][key] = value

    transport = SyntheticCNPGTransport(cluster)

    with pytest.raises(ValueError):
        transport.submit(
            expected_uid="test-cluster-uid",
            expected_resource_version="100",
        )

    assert transport.calls == 0


def test_accepted_is_not_verified(cluster):
    transport = SyntheticCNPGTransport(cluster)

    _, receipt = transport.submit(
        expected_uid="test-cluster-uid",
        expected_resource_version="100",
    )

    assert receipt.accepted
    assert not receipt.reconcile_required
    assert receipt.reason == (
        "CNPG_PATCH_ACCEPTED_NOT_VERIFIED"
    )

    assert transport.calls == 1
    assert_no_authority(receipt)


def test_duplicate_submission(cluster):
    transport = SyntheticCNPGTransport(cluster)

    kwargs = {
        "expected_uid": "test-cluster-uid",
        "expected_resource_version": "100",
    }

    transport.submit(**kwargs)

    with pytest.raises(RuntimeError):
        transport.submit(**kwargs)

    assert transport.calls == 1


@pytest.mark.parametrize(
    "mode",
    [
        "missing",
        "wrong_uid",
        "same_version",
        "missing_version",
        "replica_enabled",
        "wrong_namespace",
        "wrong_name",
        "deleting",
    ],
)
def test_invalid_response_requires_reconciliation(
    cluster,
    mode,
):
    cluster["metadata"]["resourceVersion"] = "101"
    cluster["spec"]["replica"]["enabled"] = False

    if mode == "missing":
        cluster = None
    elif mode == "wrong_uid":
        cluster["metadata"]["uid"] = "wrong"
    elif mode == "same_version":
        cluster["metadata"]["resourceVersion"] = "100"
    elif mode == "missing_version":
        del cluster["metadata"]["resourceVersion"]
    elif mode == "replica_enabled":
        cluster["spec"]["replica"]["enabled"] = True
    elif mode == "wrong_namespace":
        cluster["metadata"]["namespace"] = "default"
    elif mode == "wrong_name":
        cluster["metadata"]["name"] = "wrong"
    elif mode == "deleting":
        cluster["metadata"]["deletionTimestamp"] = "now"

    receipt = assess_transport_response(
        response=cluster,
        expected_uid="test-cluster-uid",
        previous_resource_version="100",
    )

    assert not receipt.accepted
    assert receipt.reconcile_required
    assert_no_authority(receipt)
