import httpx

from app.core.standby_readiness import check_standby_readiness
from app.models.readiness import (
    StandbyReadinessInput,
    StandbyReadinessResult,
)
from app.services.k3s_collector import collect_k3s_node_readiness
from app.services.cnpg_collector import collect_cnpg_cluster_health
from app.services.replication_lag_collector import collect_replication_lag
from app.services.replication_health_collector import collect_replication_health


def evaluate_standby_from_collectors(
    core_v1_api,
    custom_objects_api,
    http_client: httpx.Client,
    namespace: str,
    cluster_name: str,
    prometheus_url: str,
    replication_lag_query: str,
    replication_health_query: str,
    max_replication_lag_seconds: float = 5.0,
) -> StandbyReadinessResult:
    """Evaluate collected mock/read-only data; never execute recovery."""

    k3s_ready = collect_k3s_node_readiness(core_v1_api)

    cnpg_healthy = collect_cnpg_cluster_health(
        custom_objects_api,
        namespace=namespace,
        cluster_name=cluster_name,
    )

    lag_seconds = collect_replication_lag(
        http_client=http_client,
        prometheus_url=prometheus_url,
        query=replication_lag_query,
    )

    replication_healthy = collect_replication_health(
        http_client=http_client,
        prometheus_url=prometheus_url,
        query=replication_health_query,
    )

    readiness_input = StandbyReadinessInput(
        k3s_nodes_ready=k3s_ready,
        cnpg_cluster_healthy=cnpg_healthy,
        replication_healthy=replication_healthy,
        replication_lag_seconds=lag_seconds,
    )

    return check_standby_readiness(
        readiness_input,
        max_replication_lag_seconds=max_replication_lag_seconds,
    )
