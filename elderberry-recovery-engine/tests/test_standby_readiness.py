import math

import pytest

from app.core.standby_readiness import check_standby_readiness
from app.models.readiness import StandbyReadinessInput


def make_input(**overrides):
    values = {
        "k3s_nodes_ready": True,
        "cnpg_cluster_healthy": True,
        "replication_healthy": True,
        "replication_lag_seconds": 2.0,
    }
    values.update(overrides)
    return StandbyReadinessInput(**values)


@pytest.mark.parametrize(
    "overrides, expected",
    [
        ({}, "READY"),
        ({"k3s_nodes_ready": False}, "NOT_READY"),
        ({"cnpg_cluster_healthy": False}, "NOT_READY"),
        ({"replication_healthy": False}, "NOT_READY"),
        ({"replication_lag_seconds": 10.0}, "NOT_READY"),
        ({"replication_healthy": None}, "UNKNOWN"),
        ({"replication_lag_seconds": None}, "UNKNOWN"),
    ],
)
def test_standby_readiness_status(overrides, expected):
    result = check_standby_readiness(make_input(**overrides))

    assert result.status.value == expected
    assert result.ready is (expected == "READY")


@pytest.mark.parametrize(
    "threshold",
    [-1.0, math.nan, math.inf, -math.inf],
)
def test_invalid_replication_lag_threshold(threshold):
    with pytest.raises(ValueError):
        check_standby_readiness(
            make_input(),
            max_replication_lag_seconds=threshold,
        )


@pytest.mark.parametrize(
    "lag, expected",
    [
        (0.5, "READY"),
        (4.9, "READY"),
        (5.0, "READY"),
        (5.1, "NOT_READY"),
        (6.0, "NOT_READY"),
        (None, "UNKNOWN"),
    ],
)
def test_replication_lag_threshold_boundaries(lag, expected):
    result = check_standby_readiness(
        make_input(replication_lag_seconds=lag),
        max_replication_lag_seconds=5.0,
    )

    assert result.status.value == expected
    assert result.ready is (expected == "READY")
