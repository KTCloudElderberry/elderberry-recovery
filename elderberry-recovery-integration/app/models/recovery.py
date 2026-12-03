from enum import Enum

from pydantic import BaseModel, Field


class RecoveryMode(str, Enum):
    AUTO = "AUTO"
    MANUAL = "MANUAL"


class RecoveryStatus(str, Enum):
    DETECTED = "DETECTED"
    VALIDATING = "VALIDATING"
    WAITING_APPROVAL = "WAITING_APPROVAL"
    RECOVERING = "RECOVERING"
    VERIFYING = "VERIFYING"
    COMPLETED = "COMPLETED"
    HOLD = "HOLD"
    FAILED = "FAILED"


class RecoveryState(BaseModel):
    event_id: str = Field(min_length=1)
    status: RecoveryStatus = RecoveryStatus.DETECTED
    reason: str = ""
