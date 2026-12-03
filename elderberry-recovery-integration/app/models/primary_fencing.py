"""Internal Primary Fencing request and evidence models.

These models describe fencing operations and observations.
They do not execute infrastructure changes or authorize promotion.
"""

from datetime import datetime
from enum import Enum
from typing import Annotated

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    StringConstraints,
    model_validator,
)


Identifier = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=128,
    ),
]

TargetIdentifier = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=512,
    ),
]

Reason = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=1024,
    ),
]


class FencingExecutionStatus(str, Enum):
    REQUESTED = "REQUESTED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class FencingVerificationStatus(str, Enum):
    VERIFIED = "VERIFIED"
    NOT_FENCED = "NOT_FENCED"
    UNKNOWN = "UNKNOWN"


class FencingRequest(BaseModel):
    """Identity of one intended fencing operation.

    The target must originate from trusted internal configuration.
    Model validation alone does not establish target authorization.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    event_id: Identifier
    incident_id: Identifier
    operation_id: Identifier
    target_id: TargetIdentifier
    requested_at: AwareDatetime


class FencingExecutionResult(BaseModel):
    """Result of submitting a fencing operation.

    REQUESTED never means that the primary is safely fenced.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: FencingRequest
    status: FencingExecutionStatus
    executor: Identifier
    completed_at: AwareDatetime
    reason: Reason

    @model_validator(mode="after")
    def validate_execution_timestamps(self):
        if self.completed_at < self.request.requested_at:
            raise ValueError(
                "Execution result predates fencing request"
            )

        return self


class FencingVerificationResult(BaseModel):
    """Independent observation of the original primary.

    VERIFIED is an evidence claim, not execution authority.
    Authenticity, freshness and target identity must be checked
    by the internal verification service.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: FencingRequest
    status: FencingVerificationStatus
    verifier: Identifier
    checked_at: AwareDatetime
    reason: Reason

    evidence_reference: TargetIdentifier | None = None

    write_block_confirmed: bool = False
    persistent_fence_confirmed: bool = False

    @model_validator(mode="after")
    def validate_verification(self):
        if self.checked_at < self.request.requested_at:
            raise ValueError(
                "Verification predates fencing request"
            )

        if self.status == FencingVerificationStatus.VERIFIED:
            if not self.write_block_confirmed:
                raise ValueError(
                    "Verified fencing requires confirmed write blocking"
                )

            if not self.persistent_fence_confirmed:
                raise ValueError(
                    "Verified fencing requires persistent fencing"
                )

            if not self.evidence_reference:
                raise ValueError(
                    "Verified fencing requires an evidence reference"
                )

        elif (
            self.write_block_confirmed
            and self.persistent_fence_confirmed
        ):
            raise ValueError(
                "Unverified status conflicts with confirmed fencing"
            )

        return self
