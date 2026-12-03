import httpx

from app.core.config import RecoverySettings
from app.services.recovery_readiness_provider import RecoveryReadinessProvider


def create_readiness_provider(
    settings: RecoverySettings,
    core_v1_api: object | None = None,
    custom_objects_api: object | None = None,
    http_client: httpx.Client | None = None,
) -> RecoveryReadinessProvider | None:
    """Build a read-only provider using trusted, supplied clients.

    No network clients are created and no infrastructure is contacted.
    Missing configuration or clients result in None (fail-closed).
    """

    if not settings.readiness_configured:
        return None

    if (
        core_v1_api is None
        or custom_objects_api is None
        or http_client is None
    ):
        return None

    return RecoveryReadinessProvider(
        core_v1_api=core_v1_api,
        custom_objects_api=custom_objects_api,
        http_client=http_client,
        namespace=settings.cnpg_namespace,
        cluster_name=settings.cnpg_cluster_name,
        prometheus_url=settings.prometheus_url,
        replication_lag_query=settings.replication_lag_query,
        replication_health_query=settings.replication_health_query,
        max_replication_lag_seconds=settings.max_replication_lag_seconds,
    )
