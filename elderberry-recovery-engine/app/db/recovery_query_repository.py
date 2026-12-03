"""Read-only queries for recovery events and audit history."""

from app.db.database import get_connection


def list_recovery_events(limit: int = 50) -> list[dict]:
    """Return recent recovery events, newest first."""
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")

    with get_connection() as connection:
        rows = connection.execute(
            """
            SELECT event_id, incident_id, failure_type, source, detected_at,
                   description, status, reason,
                   incident_status, closed_at, closed_by, close_reason
            FROM recovery_events
            ORDER BY detected_at DESC, event_id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()

    return [dict(row) for row in rows]


def get_recovery_event(event_id: str) -> dict | None:
    """Return one recovery event or None if not found."""
    with get_connection() as connection:
        row = connection.execute(
            """
            SELECT event_id, incident_id, failure_type, source, detected_at,
                   description, status, reason,
                   incident_status, closed_at, closed_by, close_reason
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

    return dict(row) if row is not None else None


def get_recovery_history(event_id: str) -> list[dict]:
    """Return audit entries in transition order."""
    with get_connection() as connection:
        rows = connection.execute(
            """
            SELECT id, event_id, from_status, to_status,
                   reason, created_at
            FROM recovery_audit_logs
            WHERE event_id = ?
            ORDER BY id ASC
            """,
            (event_id,),
        ).fetchall()

    return [dict(row) for row in rows]



def get_recovery_event_by_incident_id(
    incident_id: str,
) -> dict | None:
    """Return an existing recovery event for an incident."""
    with get_connection() as connection:
        row = connection.execute(
            """
            SELECT event_id, incident_id, failure_type,
                   source, detected_at, description,
                   status, reason
            FROM recovery_events
            WHERE incident_id = ?
            """,
            (incident_id,),
        ).fetchone()

    return dict(row) if row is not None else None


def save_followup_diagnosis_event(
    external_event_id: str,
    incident_id: str,
    failure_type: str,
    source: str,
    detected_at: str,
    diagnosis_payload: dict | None = None,
) -> tuple[str, dict | None]:
    """Atomically record a follow-up diagnosis without changing recovery state."""
    from datetime import datetime

    payload = diagnosis_payload or {}
    status = payload.get("status", "firing")
    resolved_at = payload.get("resolved_at")
    payload_hash = payload.get("payload_sha256")

    if status not in ("firing", "resolved"):
        raise ValueError("Invalid diagnosis status")

    if status == "firing" and resolved_at is not None:
        raise ValueError("Invalid firing timestamp")

    if status == "resolved" and resolved_at is None:
        raise ValueError("Missing resolution timestamp")

    if payload_hash is not None:
        if (
            type(payload_hash) is not str
            or len(payload_hash) != 64
            or any(
                c not in "0123456789abcdef"
                for c in payload_hash
            )
        ):
            raise ValueError("Invalid payload digest")

    if status == "resolved" and payload_hash is None:
        raise ValueError("Resolved requires payload digest")

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        existing_history = connection.execute(
            """
            SELECT incident_id, recovery_event_id, failure_type,
                   status, resolved_at, payload_sha256
            FROM diagnosis_event_history
            WHERE external_event_id = ?
            """,
            (external_event_id,),
        ).fetchone()

        if existing_history is not None:
            if (
                existing_history["incident_id"] != incident_id
                or existing_history["failure_type"] != failure_type
                or existing_history["status"] != status
                or existing_history["resolved_at"] != resolved_at
                or payload_hash is None
                or existing_history["payload_sha256"] != payload_hash
            ):
                return "conflict", None

            recovery = connection.execute(
                """
                SELECT event_id, incident_id, failure_type,
                       source, detected_at, description,
                       status, reason
                FROM recovery_events
                WHERE event_id = ?
                """,
                (existing_history["recovery_event_id"],),
            ).fetchone()

            return "duplicate", dict(recovery) if recovery else None

        recovery = connection.execute(
            """
            SELECT event_id, incident_id, failure_type,
                   source, detected_at, description,
                   status, reason
            FROM recovery_events
            WHERE incident_id = ?
            """,
            (incident_id,),
        ).fetchone()

        if recovery is None:
            return "not_found", None

        if recovery["failure_type"] != failure_type:
            return "conflict", None

        previous_resolution = connection.execute(
            """
            SELECT external_event_id
            FROM diagnosis_event_history
            WHERE incident_id = ?
              AND status = 'resolved'
            LIMIT 1
            """,
            (incident_id,),
        ).fetchone()

        if previous_resolution is not None:
            return "conflict", None

        if status == "resolved":
            initial = connection.execute(
                """
                SELECT detected_at
                FROM diagnosis_event_history
                WHERE incident_id = ?
                  AND status = 'firing'
                ORDER BY id ASC
                LIMIT 1
                """,
                (incident_id,),
            ).fetchone()

            if initial is None:
                return "not_found", None

            try:
                first_detected = datetime.fromisoformat(
                    initial["detected_at"]
                )
                received_detected = datetime.fromisoformat(
                    detected_at
                )
                received_resolved = datetime.fromisoformat(
                    resolved_at
                )

                if any(
                    value.tzinfo is None
                    or value.utcoffset() is None
                    for value in (
                        first_detected,
                        received_detected,
                        received_resolved,
                    )
                ):
                    return "conflict", None

                if (
                    first_detected != received_detected
                    or received_resolved < first_detected
                ):
                    return "conflict", None

            except (TypeError, ValueError):
                return "conflict", None

        connection.execute(
            """
            INSERT INTO diagnosis_event_history
            (external_event_id, incident_id, recovery_event_id,
             failure_type, source, detected_at,
             diagnosis_result_json, evidence_json,
             replication_lag_seconds, ready_pods,
             desired_pods, context_json,
             status, resolved_at, payload_sha256)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                external_event_id,
                incident_id,
                recovery["event_id"],
                failure_type,
                source,
                detected_at,
                diagnosis_payload.get("diagnosis_result_json")
                if diagnosis_payload else None,
                diagnosis_payload.get("evidence_json")
                if diagnosis_payload else None,
                diagnosis_payload.get("replication_lag_seconds")
                if diagnosis_payload else None,
                diagnosis_payload.get("ready_pods")
                if diagnosis_payload else None,
                diagnosis_payload.get("desired_pods")
                if diagnosis_payload else None,
                diagnosis_payload.get("context_json")
                if diagnosis_payload else None,
                status,
                resolved_at,
                payload_hash,
            ),
        )

        return "created", dict(recovery)
