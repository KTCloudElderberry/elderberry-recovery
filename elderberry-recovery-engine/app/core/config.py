import math
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class RecoverySettings:
    readiness_collection_enabled: bool = False
    kubeconfig_path: str | None = None
    cnpg_namespace: str = "database"
    cnpg_cluster_name: str = "standby-db"
    prometheus_url: str | None = None
    replication_lag_query: str | None = None
    replication_health_query: str | None = None
    max_replication_lag_seconds: float = 5.0

    def __post_init__(self):
        if (
            not math.isfinite(self.max_replication_lag_seconds)
            or self.max_replication_lag_seconds < 0
        ):
            raise ValueError(
                "Maximum replication lag must be finite "
                "and non-negative"
            )

    @property
    def readiness_configured(self) -> bool:
        return (
            self.readiness_collection_enabled
            and bool(self.kubeconfig_path)
            and bool(self.cnpg_namespace)
            and bool(self.cnpg_cluster_name)
            and bool(self.prometheus_url)
            and bool(self.replication_lag_query)
            and bool(self.replication_health_query)
        )


def load_recovery_settings() -> RecoverySettings:
    """Load server-side configuration; collection is disabled by default."""

    return RecoverySettings(
        readiness_collection_enabled=(
            os.getenv("ELDERBERRY_READINESS_ENABLED", "").lower() == "true"
        ),
        kubeconfig_path=os.getenv("ELDERBERRY_KUBECONFIG") or None,
        cnpg_namespace=os.getenv(
            "ELDERBERRY_CNPG_NAMESPACE", "database"
        ),
        cnpg_cluster_name=os.getenv(
            "ELDERBERRY_CNPG_CLUSTER", "standby-db"
        ),
        prometheus_url=os.getenv("ELDERBERRY_PROMETHEUS_URL") or None,
        replication_lag_query=os.getenv(
            "ELDERBERRY_REPLICATION_LAG_QUERY"
        ) or None,
        replication_health_query=os.getenv(
            "ELDERBERRY_REPLICATION_HEALTH_QUERY"
        ) or None,
        max_replication_lag_seconds=float(
            os.getenv(
                "ELDERBERRY_MAX_REPLICATION_LAG_SECONDS",
                "5.0",
            )
        ),
    )
