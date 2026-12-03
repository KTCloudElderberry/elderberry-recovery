"""Guarded HOLD reevaluation persistence.

Reevaluation records a decision only.
It never changes recovery status or authorizes recovery execution.
"""

from datetime import datetime, timezone

from app.db.database import get_connection


class IncidentReevaluationConflict(ValueError):
    """Raised when an incident cannot be reevaluated."""


def reevaluate_incident_guarded(
    incident_id: str,
    actor: str,
) -> dict:
    """Record a fail-closed HOLD reevaluation atomically."""

    if not incident_id or not incident_id.strip():
        raise ValueError("incident_id is required")

    if not actor or not actor.strip():
        raise ValueError("actor is required")

    incident_id = incident_id.strip()
    actor = actor.strip()

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        event = connection.execute(
            """
            SELECT event_id, incident_id, incident_status, status
            FROM recovery_events
            WHERE incident_id = ?
            """,
            (incident_id,),
        ).fetchone()

        if event is None:
            raise IncidentReevaluationConflict(
                "Incident not found"
            )

        if event["incident_status"] != "OPEN":
            raise IncidentReevaluationConflict(
                "Incident is not OPEN"
            )

        if event["status"] != "HOLD":
            raise IncidentReevaluationConflict(
                "Recovery is not HOLD"
            )

        lock = connection.execute(
            """
            SELECT lock_name
            FROM recovery_execution_locks
            WHERE event_id = ?
               OR lock_name = 'GLOBAL_RECOVERY'
            LIMIT 1
            """,
            (event["event_id"],),
        ).fetchone()

        if lock is not None:
            raise IncidentReevaluationConflict(
                "Recovery execution lock is active"
            )

        # No trusted infrastructure safety provider is connected.
        # Diagnosis evidence must not authorize recovery.
        result = "HOLD"
        reason = (
            "Trusted infrastructure safety evidence unavailable; "
            "recovery remains on HOLD"
        )

        created_at = datetime.now(timezone.utc).isoformat()

        cursor = connection.execute(
            """
            INSERT INTO incident_reevaluation_logs
            (event_id, actor, result, reason, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                event["event_id"],
                actor,
                result,
                reason,
                created_at,
            ),
        )

        return {
            "id": cursor.lastrowid,
            "event_id": event["event_id"],
            "incident_id": event["incident_id"],
            "incident_status": event["incident_status"],
            "recovery_status": event["status"],
            "actor": actor,
            "result": result,
            "reason": reason,
            "created_at": created_at,
        }


def get_incident_reevaluation_history(
    incident_id: str,
) -> list[dict] | None:
    """Return reevaluation records, or None for an unknown incident."""

    if not incident_id or not incident_id.strip():
        raise ValueError("incident_id is required")

    with get_connection() as connection:
        event = connection.execute(
            """
            SELECT event_id
            FROM recovery_events
            WHERE incident_id = ?
            """,
            (incident_id.strip(),),
        ).fetchone()

        if event is None:
            return None

        rows = connection.execute(
            """
            SELECT id, event_id, actor, result, reason, created_at
            FROM incident_reevaluation_logs
            WHERE event_id = ?
            ORDER BY id ASC
            """,
            (event["event_id"],),
        ).fetchall()

    return [dict(row) for row in rows]
