from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from kubernetes.client.exceptions import ApiException

from app.services.k3s_collector import collect_k3s_node_readiness
from app.services.cnpg_collector import collect_cnpg_cluster_health


def make_node(ready):
    return SimpleNamespace(
        status=SimpleNamespace(
            conditions=[
                SimpleNamespace(type="Ready", status=ready)
            ]
        )
    )


@pytest.mark.parametrize(
    "statuses, expected",
    [
        (["True", "True"], True),
        (["True", "False"], False),
        (["Unknown"], None),
        (["Unknown", "False"], False),
        ([], False),
    ],
)
def test_k3s_node_readiness(statuses, expected):
    api = Mock()
    api.list_node.return_value = SimpleNamespace(
        items=[make_node(status) for status in statuses]
    )

    result = collect_k3s_node_readiness(api)

    assert result is expected
    api.list_node.assert_called_once()


def test_k3s_api_error():
    api = Mock()
    api.list_node.side_effect = ApiException(status=503)

    assert collect_k3s_node_readiness(api) is None


@pytest.mark.parametrize(
    "desired, ready, phase, expected",
    [
        (2, 2, "Cluster in healthy state", True),
        (2, 1, "Cluster in healthy state", False),
        (2, 2, "Cluster in unhealthy state", False),
        (2, 3, "Cluster in healthy state", None),
        (0, 0, "Cluster in healthy state", None),
    ],
)
def test_cnpg_cluster_health(desired, ready, phase, expected):
    api = Mock()
    api.get_namespaced_custom_object.return_value = {
        "spec": {"instances": desired},
        "status": {
            "readyInstances": ready,
            "phase": phase,
        },
    }

    result = collect_cnpg_cluster_health(
        api,
        namespace="database",
        cluster_name="standby-db",
    )

    assert result is expected
    api.get_namespaced_custom_object.assert_called_once()


def test_cnpg_api_error():
    api = Mock()
    api.get_namespaced_custom_object.side_effect = (
        ApiException(status=503)
    )

    assert collect_cnpg_cluster_health(
        api,
        namespace="database",
        cluster_name="standby-db",
    ) is None
