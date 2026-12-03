"""Infrastructure safety evidence metadata.

This model records observations only.
Constructing this model does NOT authorize recovery.
"""

from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


class SafetyCheckStatus(str, Enum):
    PASS = "PASS"
    FAIL = "FAIL"
    UNKNOWN = "UNKNOWN"


class SafetyCheckEvidence(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: SafetyCheckStatus
    provider: str = Field(min_length=1, max_length=128)
    checked_at: datetime
    reason: str = Field(default="", max_length=1024)


class TrustedSafetyEvidence(BaseModel):
    model_config = ConfigDict(extra="forbid")

    incident_id: str = Field(min_length=1, max_length=128)

    recovery_site: SafetyCheckEvidence
    primary_fencing: SafetyCheckEvidence
    replication: SafetyCheckEvidence
    standby_readiness: SafetyCheckEvidence

    collected_at: datetime

    # Metadata only. Trust must be established by an internal
    # provider boundary, never by caller-supplied field values.
