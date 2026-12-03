"""Read-only diagnosis history for an incident.

Diagnosis metadata is informational, not trusted recovery authorization.
"""

import json

from app.db.database import get_connection


def get_incident_diagnosis_history(
    incident_id: str,
) -> list[dict] | None:
    """Return diagnosis history, or None when the incident is unknown."""
    if not incident_id or not incident_id.strip():
        raise ValueError("incident_id is required")

    incident_id = incident_id.strip()

    with get_connection() as connection:
        incident = connection.execute(
            """
            SELECT event_id
            FROM recovery_events
            WHERE incident_id = ?
            """,
            (incident_id,),
        ).fetchone()

        if incident is None:
            return None

        rows = connection.execute(
            """
            SELECT
                id,
                external_event_id,
                incident_id,
                recovery_event_id,
                failure_type,
                source,
                detected_at,
                received_at,
                diagnosis_result_json,
                evidence_json,
                replication_lag_seconds,
                ready_pods,
                desired_pods,
                context_json,
                status,
                resolved_at
            FROM diagnosis_event_history
            WHERE incident_id = ?
              AND recovery_event_id = ?
            ORDER BY id ASC
            """,
            (incident_id, incident["event_id"]),
        ).fetchall()

    history = []

    for row in rows:
        item = dict(row)

        for column, output_field in (
            ("diagnosis_result_json", "diagnosis_result"),
            ("evidence_json", "evidence"),
            ("context_json", "context"),
        ):
            raw_value = item.pop(column)
            item[output_field] = (
                json.loads(raw_value)
                if raw_value is not None
                else None
            )

        history.append(item)

    return history
