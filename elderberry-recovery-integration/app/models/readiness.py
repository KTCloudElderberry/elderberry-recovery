from enum import Enum

from pydantic import BaseModel, Field


class ReadinessStatus(str, Enum):
    READY = "READY"
    NOT_READY = "NOT_READY"
    UNKNOWN = "UNKNOWN"


class StandbyReadinessInput(BaseModel):
    k3s_nodes_ready: bool | None = None
    cnpg_cluster_healthy: bool | None = None
    replication_healthy: bool | None = None
    replication_lag_seconds: float | None = Field(
        default=None,
        ge=0,
        allow_inf_nan=False,
    )


class StandbyReadinessResult(BaseModel):
    status: ReadinessStatus
    ready: bool
    reasons: list[str] = Field(default_factory=list)
