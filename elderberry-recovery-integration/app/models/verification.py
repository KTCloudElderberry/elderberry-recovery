from enum import Enum

from pydantic import BaseModel, Field


class VerificationStatus(str, Enum):
    VERIFIED = "VERIFIED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class RecoveryVerificationInput(BaseModel):
    k3s_nodes_ready: bool | None = None
    cnpg_cluster_healthy: bool | None = None
    postgres_connection_success: bool | None = None
    postgres_read_query_success: bool | None = None


class RecoveryVerificationResult(BaseModel):
    status: VerificationStatus
    verified: bool
    reasons: list[str] = Field(default_factory=list)
