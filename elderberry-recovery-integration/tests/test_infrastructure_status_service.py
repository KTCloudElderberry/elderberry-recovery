from unittest.mock import patch

import pytest

from app.models.infrastructure import InfrastructureStatus
from app.services.infrastructure_status_service import (
    collect_infrastructure_status,
)


@pytest.mark.parametrize(
    "k3s,cnpg,replication,lag,expected",
    [
        (True, True, True, 0.5, InfrastructureStatus.READY),
        (False, True, True, 0.5, InfrastructureStatus.NOT_READY),
        (False, None, True, None, InfrastructureStatus.NOT_READY),
        (True, None, True, None, InfrastructureStatus.UNKNOWN),
        (True, True, True, None, InfrastructureStatus.UNKNOWN),
        (None, None, None, None, InfrastructureStatus.UNKNOWN),
    ],
)
def test_infrastructure_collection_status_priority(
    k3s, cnpg, replication, lag, expected
):
    with (
        patch(
            "app.services.infrastructure_status_service."
            "collect_k3s_node_readiness",
            return_value=k3s,
        ),
        patch(
            "app.services.infrastructure_status_service."
            "collect_cnpg_cluster_health",
            return_value=cnpg,
        ),
        patch(
            "app.services.infrastructure_status_service."
            "collect_replication_lag",
            return_value=lag,
        ),
        patch(
            "app.services.infrastructure_status_service."
            "collect_replication_health",
            return_value=replication,
        ),
    ):
        result = collect_infrastructure_status(
            core_v1_api=object(),
            custom_objects_api=object(),
            http_client=object(),
            namespace="database",
            cluster_name="standby-db",
            prometheus_url="http://prometheus.test",
            replication_lag_query="test_lag",
            replication_health_query="test_health",
        )

    assert result.collection_status == expected


@pytest.mark.parametrize(
    "lag, expected",
    [
        (0.5, InfrastructureStatus.READY),
        (4.9, InfrastructureStatus.READY),
        (5.0, InfrastructureStatus.READY),
        (5.1, InfrastructureStatus.NOT_READY),
        (6.0, InfrastructureStatus.NOT_READY),
        (None, InfrastructureStatus.UNKNOWN),
    ],
)
def test_infrastructure_replication_lag_threshold_boundaries(
    lag, expected
):
    with (
        patch(
            "app.services.infrastructure_status_service."
            "collect_k3s_node_readiness",
            return_value=True,
        ),
        patch(
            "app.services.infrastructure_status_service."
            "collect_cnpg_cluster_health",
            return_value=True,
        ),
        patch(
            "app.services.infrastructure_status_service."
            "collect_replication_lag",
            return_value=lag,
        ),
        patch(
            "app.services.infrastructure_status_service."
            "collect_replication_health",
            return_value=True,
        ),
    ):
        result = collect_infrastructure_status(
            core_v1_api=object(),
            custom_objects_api=object(),
            http_client=object(),
            namespace="database",
            cluster_name="standby-db",
            prometheus_url="http://prometheus.test",
            replication_lag_query="test_lag",
            replication_health_query="test_health",
            max_replication_lag_seconds=5.0,
        )

    assert result.collection_status == expected
