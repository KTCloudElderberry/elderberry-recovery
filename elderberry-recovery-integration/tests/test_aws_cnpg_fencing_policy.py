from copy import deepcopy
import sqlite3
import time

import pytest

from app.services.aws_cnpg_fencing_policy import (
    assess_cnpg_fencing,
)
from app.services.aws_cnpg_fencing_observer import (
    CNPG_CLUSTER,
    CNPG_UID,
)
from app.services.manual_fencing_mode_binding import (
    fencing_checks_complete,
    install_mode_schema,
)


@pytest.fixture
def evidence():
    now = time.time()

    pods = [
        {
            "name": f"coupon-db-{i}",
            "uid": f"test-pod-{i}",
            "ip": f"10.0.0.{i}",
            "created_at": now - 100,
            "phase": "Running",
            "deleting": False,
            "owners": [
                {"kind": "Cluster", "uid": CNPG_UID}
            ],
            "containers": [
                {
                    "name": "postgres",
                    "ready": False,
                    "running": True,
                }
            ],
        }
        for i in (1, 2)
    ]

    observation = {
        "cluster": CNPG_CLUSTER,
        "uid": CNPG_UID,
        "operator_commit": "30cca36d3",
        "hibernation": "off",
        "fenced_instances": '["*"]',
        "instances": 2,
        "instance_names": [
            p["name"] for p in pods
        ],
        "current_primary": "coupon-db-2",
        "target_primary": "coupon-db-2",
        "ready_instances": 0,
        "pods": pods,
    }

    metrics = {}

    for key in (
        "fencing",
        "fencing_timestamp",
        "up",
        "up_timestamp",
    ):
        metrics[key] = [
            {
                "metric": {
                    "namespace": "database",
                    "cluster": CNPG_CLUSTER,
                    "env": "aws",
                    "job": "cnpg",
                    "pod": p["name"],
                    "instance": p["ip"] + ":9187",
                },
                "value": [
                    now,
                    str(now - 5)
                    if key.endswith("timestamp")
                    else "1",
                ],
            }
            for p in pods
        ]

    return observation, metrics


def complete(observation, metrics):
    result = assess_cnpg_fencing(
        observation, metrics,
    )

    assert result.persistent_fencing_verified is False
    assert result.promotion_authorized is False
    assert result.execution_authorized is False

    return result.reason.startswith(
        "CNPG_DATABASE_FENCING_CHECKS_COMPLETE;"
    )


def test_complete_observation(evidence):
    assert complete(*evidence)


@pytest.mark.parametrize("key,value", [
    ("uid", "wrong"),
    ("operator_commit", "unknown"),
    ("hibernation", "on"),
    ("fenced_instances", None),
    ("fenced_instances", '["coupon-db-2"]'),
    ("ready_instances", 1),
    ("instances", 3),
    ("instance_names", ["coupon-db-2"]),
    ("current_primary", "unknown"),
    ("target_primary", "unknown"),
])
def test_invalid_cluster(evidence, key, value):
    observation, metrics = evidence
    observation[key] = value
    assert not complete(observation, metrics)


def test_ready_postgres(evidence):
    observation, metrics = evidence
    observation["pods"][0]["containers"][0]["ready"] = True
    assert not complete(observation, metrics)


def test_missing_pod(evidence):
    observation, metrics = evidence
    observation["pods"].pop()
    assert not complete(observation, metrics)


def test_duplicate_uid(evidence):
    observation, metrics = evidence
    observation["pods"][1]["uid"] = (
        observation["pods"][0]["uid"]
    )
    assert not complete(observation, metrics)


def test_missing_metrics(evidence):
    observation, _ = evidence
    assert not complete(observation, None)


def test_unfenced_metric(evidence):
    observation, metrics = evidence
    metrics["fencing"][0]["value"][1] = "0"
    assert not complete(observation, metrics)


@pytest.mark.parametrize("mode,prefix,accepted", [
    ("AWS_COMPUTE", "AWS_MANAGED", True),
    ("AWS_COMPUTE", "CNPG_DATABASE", False),
    ("CNPG_DATABASE", "AWS_MANAGED", False),
    ("CNPG_DATABASE", "CNPG_DATABASE", True),
])
def test_mode_boundary(monkeypatch, mode, prefix, accepted):
    monkeypatch.setenv(
        "ELDERBERRY_MANUAL_FENCING_MODE", mode,
    )

    assert fencing_checks_complete(
        "UNKNOWN",
        prefix + "_FENCING_CHECKS_COMPLETE;",
    ) is accepted


def test_replace_binding_blocked():
    c = sqlite3.connect(":memory:")

    try:
        c.execute("PRAGMA foreign_keys=ON")
        c.execute("""
            CREATE TABLE recovery_events (
                event_id TEXT PRIMARY KEY
            )
        """)
        c.execute("BEGIN")
        c.execute("INSERT INTO recovery_events VALUES ('e')")
        install_mode_schema(c)

        c.execute("""
            INSERT INTO manual_fencing_mode_bindings
            VALUES ('e','i','l','b','AWS_COMPUTE')
        """)

        with pytest.raises(sqlite3.IntegrityError):
            c.execute("""
                INSERT OR REPLACE
                INTO manual_fencing_mode_bindings
                VALUES ('e','i','l','b','CNPG_DATABASE')
            """)

        assert c.execute("""
            SELECT mode FROM manual_fencing_mode_bindings
        """).fetchone() == ("AWS_COMPUTE",)

    finally:
        c.close()
