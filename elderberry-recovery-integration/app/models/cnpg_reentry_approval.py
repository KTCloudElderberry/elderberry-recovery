"""Immutable CNPG reentry approval metadata."""

from datetime import datetime, timedelta
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    model_validator,
)


class CNPGReentryApproval(BaseModel):
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
    )

    approval_id: UUID
    event_id: UUID
    incident_id: UUID
    attempt_id: UUID
    operation_id: UUID

    lock_acquired_at: datetime
    original_requested_at: datetime
    approved_at: datetime
    expires_at: datetime

    @model_validator(mode="after")
    def validate_chronology(self):
        timestamps = (
            self.lock_acquired_at,
            self.original_requested_at,
            self.approved_at,
            self.expires_at,
        )

        if any(
            t.tzinfo is None or t.utcoffset() is None
            for t in timestamps
        ):
            raise ValueError("Timezone required")

        if not (
            self.lock_acquired_at
            <= self.original_requested_at
            < self.approved_at
            < self.expires_at
        ):
            raise ValueError("Invalid approval chronology")

        if (
            self.expires_at - self.approved_at
            > timedelta(seconds=30)
        ):
            raise ValueError("Approval lifetime exceeded")

        return self
