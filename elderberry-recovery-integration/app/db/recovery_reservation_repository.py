"""Internal recovery execution reservation.

Reservation is not execution authorization.
This module does not execute infrastructure changes.
"""

from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum

from app.core.incident_guard import LOCK_NAME
from app.db.database import get_connection
from app.models.events import FailureType
from app.models.recovery import RecoveryStatus


class ReservationStatus(str, Enum):
    RESERVED = "RESERVED"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True)
class ReservationResult:
    status: ReservationStatus
    event_id: str
    reason: str


def reserve_recovery_execution(
    event_id: str,
    incident_id: str,
) -> ReservationResult:
    """Atomically reserve a recovery without starting execution."""

    for identifier in (event_id, incident_id):
        if (
            not isinstance(identifier, str)
            or not identifier.strip()
            or len(identifier) > 128
        ):
            raise ValueError("Invalid recovery identifier")

    def blocked(reason: str) -> ReservationResult:
        return ReservationResult(
            status=ReservationStatus.BLOCKED,
            event_id=event_id,
            reason=reason,
        )

    with closing(get_connection()) as connection:
        with connection:
            connection.execute("BEGIN IMMEDIATE")

            event = connection.execute(
                """
                SELECT event_id, incident_id, failure_type,
                       status, incident_status
                FROM recovery_events
                WHERE event_id = ?
                """,
                (event_id,),
            ).fetchone()

            if event is None:
                return blocked("Recovery event not found")

            if event["incident_id"] != incident_id:
                return blocked("Incident identifier mismatch")

            if event["incident_status"] != "OPEN":
                return blocked("Incident is not open")

            if event["failure_type"] != (
                FailureType.SITE_OUTAGE.value
            ):
                return blocked("Unsupported failure type")

            if event["status"] != (
                RecoveryStatus.VALIDATING.value
            ):
                return blocked("Recovery is not validating")

            existing = connection.execute(
                """
                SELECT event_id
                FROM recovery_execution_locks
                WHERE lock_name = ?
                """,
                (LOCK_NAME,),
            ).fetchone()

            if existing is not None:
                if existing["event_id"] == event_id:
                    return blocked(
                        "Recovery already reserved"
                    )

                return blocked(
                    "Another recovery owns the global lock"
                )

            now = datetime.now(timezone.utc).isoformat()

            connection.execute(
                """
                INSERT INTO recovery_execution_locks
                    (lock_name, event_id, acquired_at)
                VALUES (?, ?, ?)
                """,
                (LOCK_NAME, event_id, now),
            )

            connection.execute(
                """
                INSERT INTO recovery_audit_logs
                    (event_id, from_status, to_status,
                     reason, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    RecoveryStatus.VALIDATING.value,
                    RecoveryStatus.VALIDATING.value,
                    "Execution reserved; authorization pending",
                    now,
                ),
            )

    return ReservationResult(
        status=ReservationStatus.RESERVED,
        event_id=event_id,
        reason="Recovery execution lock acquired",
    )
