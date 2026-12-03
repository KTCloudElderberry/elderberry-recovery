from fastapi import APIRouter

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

    import os

    if os.getenv(
        "ELDERBERRY_LIVE_DASHBOARD_ENABLED", ""
    ).lower() == "true":
        return get_live_dashboard_status()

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
                http_client=lifecycle.http_client,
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


def get_live_dashboard_status():
    import httpx

    from pathlib import Path
    from kubernetes import client, config

    from app.services.infrastructure_status_service import (
        collect_live_dashboard_status,
    )

    try:
        settings = load_recovery_settings()

        expected_path = (
            Path.home() / ".kube/recovery-engine.yaml"
        )

        if not settings.kubeconfig_path:
            return unknown_infrastructure_status()

        path = Path(settings.kubeconfig_path)

        if (
            path != expected_path
            or not path.is_file()
            or path.is_symlink()
            or settings.cnpg_namespace != "database"
            or settings.cnpg_cluster_name != "example-db-onprem"
            or settings.prometheus_url
                != "http://192.0.2.121:9090"
        ):
            return unknown_infrastructure_status()

        configuration = client.Configuration()

        config.load_kube_config(
            config_file=str(path),
            client_configuration=configuration,
            persist_config=False,
        )

        if (
            configuration.verify_ssl is not True
            or configuration.host.rstrip("/")
                != "https://192.0.2.40:6443"
        ):
            return unknown_infrastructure_status()

        configuration.retries = 0

        with client.ApiClient(configuration) as api:
            with httpx.Client(
                timeout=5.0,
                trust_env=False,
                follow_redirects=False,
            ) as http:

                return collect_live_dashboard_status(
                    core_v1_api=client.CoreV1Api(api),
                    custom_objects_api=client.CustomObjectsApi(api),
                    http_client=http,
                    namespace=settings.cnpg_namespace,
                    cluster_name=settings.cnpg_cluster_name,
                    prometheus_url=settings.prometheus_url,
                    max_replication_lag_seconds=(
                        settings.max_replication_lag_seconds
                    ),
                )

    except Exception:
        return unknown_infrastructure_status()
