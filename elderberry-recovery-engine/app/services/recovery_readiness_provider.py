from dataclasses import dataclass

import httpx

from app.models.readiness import StandbyReadinessResult
from app.services.standby_readiness_service import (
    evaluate_standby_from_collectors,
)


@dataclass
class RecoveryReadinessProvider:
    """Read-only standby readiness provider.

    Clients and configuration must be supplied by trusted server-side code.
    This provider never performs recovery actions.
    """

    core_v1_api: object
    custom_objects_api: object
    http_client: httpx.Client
    namespace: str
    cluster_name: str
    prometheus_url: str
    replication_lag_query: str
    replication_health_query: str
    max_replication_lag_seconds: float = 5.0

    def __call__(self) -> StandbyReadinessResult:
        return evaluate_standby_from_collectors(
            core_v1_api=self.core_v1_api,
            custom_objects_api=self.custom_objects_api,
            http_client=self.http_client,
            namespace=self.namespace,
            cluster_name=self.cluster_name,
            prometheus_url=self.prometheus_url,
            replication_lag_query=self.replication_lag_query,
            replication_health_query=self.replication_health_query,
            max_replication_lag_seconds=self.max_replication_lag_seconds,
        )
