from collections.abc import Callable

import httpx
from kubernetes import client, config

from app.core.config import RecoverySettings
from app.services.recovery_client_lifecycle import RecoveryClientLifecycle


def create_recovery_clients(
    settings: RecoverySettings,
    kube_client_factory: Callable[[str], object] | None = None,
    http_client_factory: Callable[[], httpx.Client] | None = None,
) -> RecoveryClientLifecycle | None:
    """Create owned read-only clients only when readiness is configured."""

    if not settings.readiness_configured:
        return None

    if kube_client_factory is None:
        kube_client_factory = lambda path: config.new_client_from_config(
            config_file=path,
            persist_config=False,
        )

    if http_client_factory is None:
        http_client_factory = lambda: httpx.Client(timeout=5.0)

    lifecycle = RecoveryClientLifecycle()

    try:
        lifecycle.kube_api_client = kube_client_factory(
            settings.kubeconfig_path
        )
        lifecycle.owns_kube_api_client = True

        lifecycle.core_v1_api = client.CoreV1Api(
            api_client=lifecycle.kube_api_client
        )
        lifecycle.custom_objects_api = client.CustomObjectsApi(
            api_client=lifecycle.kube_api_client
        )

        lifecycle.http_client = http_client_factory()
        lifecycle.owns_http_client = True

        return lifecycle

    except Exception:
        lifecycle.close()
        raise
