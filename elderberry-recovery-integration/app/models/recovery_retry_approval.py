from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID


def require_uuid(value):
    if type(value) is not str:
        raise ValueError("Invalid identifier")
    if str(UUID(value)) != value:
        raise ValueError("Noncanonical identifier")


def require_timestamp(value):
    if not isinstance(value, datetime):
        raise ValueError("Invalid timestamp")
    if value.utcoffset() is None:
        raise ValueError("Timezone required")


@dataclass(frozen=True)
class RecoveryRetryApproval:
    approval_id: str
    event_id: str
    incident_id: str
    previous_attempt_id: str
    previous_operation_id: str
    previous_lock_acquired_at: str
    approved_at: datetime
    approved_by: str

    def __post_init__(self):
        identifiers = (
            self.approval_id,
            self.event_id,
            self.incident_id,
            self.previous_attempt_id,
            self.previous_operation_id,
        )

        for value in identifiers:
            require_uuid(value)

        if len(set(identifiers)) != len(identifiers):
            raise ValueError("Conflicting identities")

        previous_lock = datetime.fromisoformat(
            self.previous_lock_acquired_at
        )

        require_timestamp(previous_lock)
        require_timestamp(self.approved_at)

        if self.approved_at < previous_lock:
            raise ValueError("Invalid approval chronology")

        if (
            type(self.approved_by) is not str
            or not self.approved_by.strip()
        ):
            raise ValueError("Administrator identity required")

    def require_fresh(self, *, now):
        require_timestamp(now)

        age = (
            now.astimezone(timezone.utc)
            - self.approved_at.astimezone(timezone.utc)
        ).total_seconds()

        if not 0 <= age <= 30:
            raise PermissionError("Retry approval expired")

    @property
    def execution_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False
