from dataclasses import dataclass

import httpx

from app.core.config import RecoverySettings
from app.services.recovery_readiness_factory import create_readiness_provider
from app.services.recovery_readiness_provider import RecoveryReadinessProvider


@dataclass
class RecoveryClientLifecycle:
    """Manage trusted, externally supplied read-only clients."""

    core_v1_api: object | None = None
    custom_objects_api: object | None = None
    http_client: httpx.Client | None = None
    owns_http_client: bool = False
    kube_api_client: object | None = None
    owns_kube_api_client: bool = False

    def create_provider(
        self,
        settings: RecoverySettings,
    ) -> RecoveryReadinessProvider | None:
        return create_readiness_provider(
            settings=settings,
            core_v1_api=self.core_v1_api,
            custom_objects_api=self.custom_objects_api,
            http_client=self.http_client,
        )

    def close(self) -> None:
        """Close only clients owned by this lifecycle."""
        try:
            if self.owns_http_client and self.http_client is not None:
                try:
                    self.http_client.close()
                finally:
                    self.http_client = None
        finally:
            if self.owns_kube_api_client and self.kube_api_client is not None:
                try:
                    self.kube_api_client.close()
                finally:
                    self.kube_api_client = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
        return False
