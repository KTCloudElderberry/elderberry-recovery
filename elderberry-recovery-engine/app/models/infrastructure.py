from datetime import datetime
from enum import Enum

from pydantic import BaseModel, Field


class InfrastructureStatus(str, Enum):
    READY = "READY"
    NOT_READY = "NOT_READY"
    UNKNOWN = "UNKNOWN"


class StandbyInfrastructureStatus(BaseModel):
    k3s_nodes: InfrastructureStatus = InfrastructureStatus.UNKNOWN
    cnpg_cluster: InfrastructureStatus = InfrastructureStatus.UNKNOWN
    replication_health: InfrastructureStatus = InfrastructureStatus.UNKNOWN
    replication_lag_seconds: float | None = Field(
        default=None,
        ge=0,
        allow_inf_nan=False,
    )


class InfrastructureStatusResponse(BaseModel):
    collection_status: InfrastructureStatus
    standby: StandbyInfrastructureStatus
    collected_at: datetime
