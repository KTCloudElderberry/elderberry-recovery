import time

from fastapi import APIRouter


class DashboardPrometheusClient:
    """Read-only dashboard queries with bounded evaluation delay."""

    def __init__(self, client):
        self._client = client

    def get(self, url, *, params, timeout):
        params = dict(params)
        params["time"] = time.time() - 2
        return self._client.get(
            url, params=params, timeout=timeout
        )


from app.core.config import load_recovery_settings
from app.models.infrastructure import InfrastructureStatusResponse
from app.services.infrastructure_status_service import (
    collect_infrastructure_status,
    unknown_infrastructure_status,
)
from app.services.recovery_client_factory import create_recovery_clients


router = APIRouter(
    prefix="/api/v1/infrastructure",
    tags=["Infrastructure"],
)


@router.get("/status", response_model=InfrastructureStatusResponse)
def get_infrastructure_status() -> InfrastructureStatusResponse:
    """Read standby infrastructure status without recovery actions."""

    settings = load_recovery_settings()

    if not settings.readiness_configured:
        return unknown_infrastructure_status()

    try:
        lifecycle = create_recovery_clients(settings)
    except Exception:
        return unknown_infrastructure_status()

    if lifecycle is None:
        return unknown_infrastructure_status()

    try:
        with lifecycle:
            return collect_infrastructure_status(
                core_v1_api=lifecycle.core_v1_api,
                custom_objects_api=lifecycle.custom_objects_api,
                http_client=DashboardPrometheusClient(lifecycle.http_client),
                namespace=settings.cnpg_namespace,
                cluster_name=settings.cnpg_cluster_name,
                prometheus_url=settings.prometheus_url,
                replication_lag_query=settings.replication_lag_query,
                replication_health_query=settings.replication_health_query,
                max_replication_lag_seconds=settings.max_replication_lag_seconds,
            )
    except Exception:
        # Unexpected collection errors must not report healthy status.
        return unknown_infrastructure_status()
