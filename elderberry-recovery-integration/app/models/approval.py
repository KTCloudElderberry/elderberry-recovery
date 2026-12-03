from enum import Enum

from pydantic import BaseModel, Field


class ApprovalAction(str, Enum):
    APPROVE = "APPROVE"
    REJECT = "REJECT"


class ApprovalRequest(BaseModel):
    action: ApprovalAction
    approved_by: str = Field(min_length=1)
    reason: str = Field(min_length=1)
