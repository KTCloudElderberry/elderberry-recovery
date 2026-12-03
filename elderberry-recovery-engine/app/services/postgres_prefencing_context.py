"""Read-only validation of durable pre-fencing context.

This service does not authorize or dispatch mutations.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)


class PreFencingContextError(PermissionError):
    pass


def _identifier(value):
    if (
        type(value) is not str
        or not 1 <= len(value) <= 512
        or any(
            char.isspace() or ord(char) < 33
            for char in value
        )
    ):
        raise PreFencingContextError(
            "INVALID_RECOVERY_CONTEXT_IDENTITY"
        )

    return value


@dataclass(frozen=True)
class PreFencingContext:
    event_id: str
    incident_id: str
    lock_acquired_at: datetime


class PreFencingContextValidator:

    def __init__(
        self,
        *,
        connection,
        process_lock,
    ):
        self._connection = connection
        self._process_lock = process_lock

        self._guard_repository = (
            PostgresTrustRepository(
                connection=connection,
                process_lock=process_lock,
            )
        )

    def _guard(self):
        self._guard_repository._guard()

        shadow = self._connection.execute(
            """
            SELECT name
            FROM sqlite_temp_master
            WHERE name IN (
                'recovery_events',
                'recovery_execution_locks',
                'recovery_execution_operations',
                'diagnosis_event_history'
            )
            LIMIT 1
            """
        ).fetchone()

        if shadow is not None:
            raise PreFencingContextError(
                "TEMP_RECOVERY_SCHEMA_SHADOW"
            )

    def _read_context(self, event_id):
        rows = self._connection.execute(
            """
            SELECT e.event_id,
                   e.incident_id,
                   e.incident_status,
                   e.failure_type,
                   e.status,
                   l.acquired_at
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND l.lock_name = 'GLOBAL_RECOVERY'
            """,
            (event_id,),
        ).fetchall()

        if len(rows) != 1:
            raise PreFencingContextError(
                "GLOBAL_RECOVERY_LOCK_UNAVAILABLE"
            )

        return tuple(rows[0])

    def validate(
        self,
        *,
        event_id,
        incident_id,
        lock_acquired_at,
    ):
        self._guard()

        _identifier(event_id)
        _identifier(incident_id)

        if (
            type(lock_acquired_at) is not datetime
            or lock_acquired_at.tzinfo is None
            or lock_acquired_at.utcoffset()
                != timedelta(0)
            or lock_acquired_at
                > datetime.now(timezone.utc)
        ):
            raise PreFencingContextError(
                "INVALID_RECOVERY_LOCK_TIMESTAMP"
            )

        row = self._read_context(event_id)

        if row[:5] != (
            event_id,
            incident_id,
            "OPEN",
            "SITE_OUTAGE",
            "VALIDATING",
        ):
            raise PreFencingContextError(
                "RECOVERY_EVENT_CONTEXT_MISMATCH"
            )

        try:
            durable_acquired = datetime.fromisoformat(
                row[5]
            )
        except (TypeError, ValueError) as exc:
            raise PreFencingContextError(
                "INVALID_DURABLE_LOCK_TIMESTAMP"
            ) from exc

        if (
            durable_acquired.tzinfo is None
            or durable_acquired.utcoffset()
                != timedelta(0)
            or durable_acquired != lock_acquired_at
        ):
            raise PreFencingContextError(
                "RECOVERY_LOCK_GENERATION_MISMATCH"
            )

        resolved = self._connection.execute(
            """
            SELECT 1
            FROM main.diagnosis_event_history
            WHERE recovery_event_id = ?
              AND incident_id = ?
              AND status = 'resolved'
            LIMIT 1
            """,
            (event_id, incident_id),
        ).fetchone()

        if resolved is not None:
            raise PreFencingContextError(
                "DIAGNOSIS_ALREADY_RESOLVED"
            )

        existing = self._connection.execute(
            """
            SELECT 1
            FROM main.recovery_execution_operations
            WHERE event_id = ?
            LIMIT 1
            """,
            (event_id,),
        ).fetchone()

        if existing is not None:
            raise PreFencingContextError(
                "EXISTING_EXECUTION_REQUIRES_RECONCILIATION"
            )

        if self._read_context(event_id) != row:
            raise PreFencingContextError(
                "RECOVERY_CONTEXT_CHANGED"
            )

        self._guard()

        return PreFencingContext(
            event_id=event_id,
            incident_id=incident_id,
            lock_acquired_at=durable_acquired,
        )
