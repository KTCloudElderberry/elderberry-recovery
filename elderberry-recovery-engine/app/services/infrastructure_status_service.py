from datetime import datetime, timezone

from app.models.infrastructure import (
    InfrastructureStatus,
    InfrastructureStatusResponse,
    StandbyInfrastructureStatus,
)
from app.services.k3s_collector import collect_k3s_node_readiness
from app.services.cnpg_collector import collect_cnpg_cluster_health
from app.services.replication_lag_collector import collect_replication_lag
from app.services.replication_health_collector import collect_replication_health


def normalize_status(value: bool | None) -> InfrastructureStatus:
    if value is True:
        return InfrastructureStatus.READY

    if value is False:
        return InfrastructureStatus.NOT_READY

    return InfrastructureStatus.UNKNOWN


def unknown_infrastructure_status() -> InfrastructureStatusResponse:
    return InfrastructureStatusResponse(
        collection_status=InfrastructureStatus.UNKNOWN,
        standby=StandbyInfrastructureStatus(),
        collected_at=datetime.now(timezone.utc),
    )


def collect_infrastructure_status(
    core_v1_api,
    custom_objects_api,
    http_client,
    namespace: str,
    cluster_name: str,
    prometheus_url: str,
    replication_lag_query: str,
    replication_health_query: str,
    max_replication_lag_seconds: float = 5.0,
) -> InfrastructureStatusResponse:
    """Collect read-only standby infrastructure status."""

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

    standby = StandbyInfrastructureStatus(
        k3s_nodes=normalize_status(k3s_ready),
        cnpg_cluster=normalize_status(cnpg_healthy),
        replication_health=normalize_status(replication_healthy),
        replication_lag_seconds=lag_seconds,
    )

    statuses = (
        standby.k3s_nodes,
        standby.cnpg_cluster,
        standby.replication_health,
    )

    if (
        InfrastructureStatus.NOT_READY in statuses
        or (
            lag_seconds is not None
            and lag_seconds > max_replication_lag_seconds
        )
    ):
        collection_status = InfrastructureStatus.NOT_READY
    elif (
        InfrastructureStatus.UNKNOWN in statuses
        or lag_seconds is None
    ):
        collection_status = InfrastructureStatus.UNKNOWN
    else:
        collection_status = InfrastructureStatus.READY

    return InfrastructureStatusResponse(
        collection_status=collection_status,
        standby=standby,
        collected_at=datetime.now(timezone.utc),
    )


def collect_live_dashboard_status(
    *,
    core_v1_api,
    custom_objects_api,
    http_client,
    namespace,
    cluster_name,
    prometheus_url,
    max_replication_lag_seconds=5.0,
):
    """Read-only live observations, not recovery authorization."""

    from app.services.dashboard_replication_collector import (
        collect_dashboard_replication,
    )

    k3s_ready = collect_k3s_node_readiness(core_v1_api)

    cnpg_healthy = collect_cnpg_cluster_health(
        custom_objects_api,
        namespace=namespace,
        cluster_name=cluster_name,
    )

    replication_healthy, lag_seconds = (
        collect_dashboard_replication(
            http_client=http_client,
            prometheus_url=prometheus_url,
        )
    )

    standby = StandbyInfrastructureStatus(
        k3s_nodes=normalize_status(k3s_ready),
        cnpg_cluster=normalize_status(cnpg_healthy),
        replication_health=normalize_status(
            replication_healthy
        ),
        replication_lag_seconds=lag_seconds,
    )

    statuses = (
        standby.k3s_nodes,
        standby.cnpg_cluster,
        standby.replication_health,
    )

    if (
        InfrastructureStatus.NOT_READY in statuses
        or (
            lag_seconds is not None
            and lag_seconds > max_replication_lag_seconds
        )
    ):
        collection_status = InfrastructureStatus.NOT_READY

    elif (
        InfrastructureStatus.UNKNOWN in statuses
        or lag_seconds is None
    ):
        collection_status = InfrastructureStatus.UNKNOWN

    else:
        collection_status = InfrastructureStatus.READY

    return InfrastructureStatusResponse(
        collection_status=collection_status,
        standby=standby,
        collected_at=datetime.now(timezone.utc),
    )
