from copy import deepcopy

import pytest

from app.services.aws_cnpg_fencing_metrics import (
    validate_fencing_metrics,
)


NOW = 1000.0

PODS = [
    {"name": "coupon-db-1", "ip": "10.0.0.1", "created_at": 900.0},
    {"name": "coupon-db-2", "ip": "10.0.0.2", "created_at": 900.0},
]


@pytest.fixture
def metrics():
    result = {}

    for key in (
        "fencing",
        "fencing_timestamp",
        "up",
        "up_timestamp",
    ):
        result[key] = []

        for pod in PODS:
            result[key].append({
                "metric": {
                    "namespace": "database",
                    "cluster": "coupon-db",
                    "env": "aws",
                    "job": "cnpg",
                    "pod": pod["name"],
                    "instance": pod["ip"] + ":9187",
                },
                "value": [
                    NOW,
                    "990" if key.endswith("timestamp") else "1",
                ],
            })

    return result


def accepted(metrics, pods=PODS):
    return validate_fencing_metrics(
        pods, metrics, now=NOW
    )


def test_all_instances_fenced(metrics):
    assert accepted(metrics)


def test_unfenced(metrics):
    metrics["fencing"][0]["value"][1] = "0"
    assert not accepted(metrics)


def test_scrape_down(metrics):
    metrics["up"][0]["value"][1] = "0"
    assert not accepted(metrics)


@pytest.mark.parametrize("key", [
    "fencing_timestamp",
    "up_timestamp",
])
def test_stale_sample(metrics, key):
    metrics[key][0]["value"][1] = "969"
    assert not accepted(metrics)


def test_future_sample(metrics):
    metrics["fencing_timestamp"][0]["value"][1] = "1003"
    assert not accepted(metrics)


def test_missing_instance(metrics):
    metrics["fencing"].pop()
    assert not accepted(metrics)


def test_duplicate_series(metrics):
    metrics["fencing"].append(
        deepcopy(metrics["fencing"][0])
    )
    assert not accepted(metrics)


def test_wrong_environment(metrics):
    metrics["fencing"][0]["metric"]["env"] = "onprem"
    assert not accepted(metrics)


def test_wrong_ip(metrics):
    metrics["fencing"][0]["metric"]["instance"] = "10.1.1.1:9187"
    assert not accepted(metrics)


def test_nonfinite_value(metrics):
    metrics["fencing_timestamp"][0]["value"][1] = "NaN"
    assert not accepted(metrics)


def test_empty_inventory(metrics):
    assert not accepted(metrics, [])


def test_missing_query(metrics):
    del metrics["up_timestamp"]
    assert not accepted(metrics)


def test_sample_before_pod_creation(metrics):
    pods = deepcopy(PODS)
    pods[0]["created_at"] = 995.0
    assert not accepted(metrics, pods)


def test_missing_pod_creation(metrics):
    pods = deepcopy(PODS)
    del pods[0]["created_at"]
    assert not accepted(metrics, pods)
