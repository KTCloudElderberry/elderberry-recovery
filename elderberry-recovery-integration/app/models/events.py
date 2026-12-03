from datetime import datetime, timezone
from enum import Enum
from uuid import UUID

from pydantic import BaseModel, Field


class FailureType(str, Enum):
    SITE_OUTAGE = "SITE_OUTAGE"
    RECOVERY_UNAVAILABLE = "RECOVERY_UNAVAILABLE"


class FailureEvent(BaseModel):
    event_id: UUID
    failure_type: FailureType
    source: str = Field(min_length=1)
    detected_at: datetime
    description: str = ""
