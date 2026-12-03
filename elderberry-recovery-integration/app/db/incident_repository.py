"""Guarded incident lifecycle persistence."""

from datetime import datetime, timezone
import sqlite3

from app.db.database import get_connection
from app.models.incident import IncidentCloseRequest


class IncidentLifecycleConflict(ValueError):
    """Incident lifecycle operation is not allowed."""


def _assert_completed_execution_history(
    connection, *, event_id, incident_id
):
    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )
    from app.db.recovery_stage_evidence_repository import (
        RecoveryStageEvidenceRepository,
    )

    stages = (
        "PRIMARY_FENCING",
        "CNPG_PROMOTION",
        "POSTGRES_WRITE",
        "CLOUDFLARE_DNS",
        "EXTERNAL_SERVICE",
    )

    rows = connection.execute("""
        SELECT operation_id
        FROM main.recovery_execution_operations
        WHERE event_id = ? OR incident_id = ?
        LIMIT 6
    """, (event_id, incident_id)).fetchall()

    if len(rows) != len(stages):
        raise IncidentLifecycleConflict(
            "Complete five-stage execution required"
        )

    entries = {}

    for row in rows:
        history = (
            RecoveryExecutionJournalRepository
            .read_completed_history(
                connection=connection,
                operation_id=row[0],
            )
        )

        entry = history[-1]
        operation = entry.operation
        stage = operation.stage.value

        if (
            operation.event_id != event_id
            or operation.incident_id != incident_id
            or stage not in stages
            or stage in entries
        ):
            raise IncidentLifecycleConflict(
                "Execution identity mismatch"
            )

        entries[stage] = entry

    ordered = tuple(entries[stage] for stage in stages)
    first = ordered[0].operation
    predecessors = []

    def check_context():
        if not connection.in_transaction:
            raise IncidentLifecycleConflict(
                "Historical review transaction required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise IncidentLifecycleConflict(
                "Foreign keys required"
            )

        if connection.execute("""
            SELECT 1 FROM main.recovery_execution_locks
            WHERE event_id = ?
        """, (event_id,)).fetchone():
            raise IncidentLifecycleConflict(
                "Active recovery lock exists"
            )

    evidence_reader = object.__new__(
        RecoveryStageEvidenceRepository
    )
    evidence_reader._connection = connection

    for index, entry in enumerate(ordered):
        operation = entry.operation

        if (
            operation.attempt_id != first.attempt_id
            or operation.lock_acquired_at
                != first.lock_acquired_at
            or operation.predecessor_operation_ids
                != tuple(predecessors)
            or (
                index > 0
                and ordered[index - 1].recorded_at
                    > operation.requested_at
            )
        ):
            raise IncidentLifecycleConflict(
                "Execution chain mismatch"
            )

        if operation.stage.value == "EXTERNAL_SERVICE":
            from app.db.external_service_probe_journal_repository import (
                ExternalServiceProbeJournalRepository,
            )

            ExternalServiceProbeJournalRepository.read_completed_probe_history(
                connection=connection,
                candidate=entry,
            )
        else:
            evidence_reader._load_evidence(
                operation.operation_id,
                check_context=check_context,
            )

        predecessors.append(operation.operation_id)

    check_context()


def close_incident_guarded(
    incident_id: str,
    request: IncidentCloseRequest,
) -> dict:
    """Close an incident without changing its recovery status."""

    if not isinstance(request, IncidentCloseRequest):
        raise TypeError("Validated close request required")

    if not incident_id or not incident_id.strip():
        raise ValueError("incident_id is required")

    actor = request.actor.strip()
    reason = request.reason.strip()

    if not actor or not reason:
        raise ValueError("Actor and reason are required")

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        row = connection.execute(
            """
            SELECT event_id, incident_id, incident_status,
                   status, closed_at, closed_by, close_reason
            FROM recovery_events
            WHERE incident_id = ?
            """,
            (incident_id,),
        ).fetchone()

        if row is None:
            raise IncidentLifecycleConflict(
                "Incident not found"
            )

        if row["incident_status"] != "OPEN":
            raise IncidentLifecycleConflict(
                "Incident is not OPEN"
            )

        lock = connection.execute(
            """
            SELECT lock_name
            FROM recovery_execution_locks
            WHERE event_id = ?
            """,
            (row["event_id"],),
        ).fetchone()

        if lock is not None:
            raise IncidentLifecycleConflict(
                "Incident owns an active recovery lock"
            )

        if row["status"] in (
            "DETECTED",
            "VALIDATING",
            "WAITING_APPROVAL",
            "RECOVERING",
            "VERIFYING",
        ):
            raise IncidentLifecycleConflict(
                "Recovery is not in a closable state"
            )

        # Inspect durable execution history within the same
        # write transaction as the incident closure.
        try:
            objects = connection.execute("""
                SELECT name, type
                FROM main.sqlite_master
                WHERE name IN (
                    'recovery_execution_operations',
                    'recovery_execution_journal'
                )
            """).fetchall()

            if {
                item[0]: item[1] for item in objects
            } != {
                "recovery_execution_operations": "table",
                "recovery_execution_journal": "table",
            }:
                raise IncidentLifecycleConflict(
                    "Execution journal schema unavailable"
                )

            operations = connection.execute("""
                SELECT operation_id
                FROM main.recovery_execution_operations
                WHERE event_id = ?
                   OR incident_id = ?
                LIMIT 1
            """, (
                row["event_id"],
                row["incident_id"],
            )).fetchone()

            if operations is not None:
                if row["status"] != "COMPLETED":
                    raise IncidentLifecycleConflict(
                        "Incident has durable execution history"
                    )

                try:
                    _assert_completed_execution_history(
                        connection,
                        event_id=row["event_id"],
                        incident_id=row["incident_id"],
                    )
                except Exception as error:
                    raise IncidentLifecycleConflict(
                        "Incident has durable execution history"
                    ) from error

            orphan = connection.execute("""
                SELECT j.operation_id
                FROM main.recovery_execution_journal AS j
                LEFT JOIN main.recovery_execution_operations AS o
                  ON o.operation_id = j.operation_id
                WHERE o.operation_id IS NULL
                LIMIT 1
            """).fetchone()

            if orphan is not None:
                raise IncidentLifecycleConflict(
                    "Execution journal integrity review required"
                )

        except sqlite3.Error as error:
            raise IncidentLifecycleConflict(
                "Execution journal review required"
            ) from error

        now = datetime.now(timezone.utc).isoformat()

        cursor = connection.execute(
            """
            UPDATE recovery_events
            SET incident_status = 'CLOSED',
                closed_at = ?,
                closed_by = ?,
                close_reason = ?
            WHERE event_id = ?
              AND incident_status = 'OPEN'
            """,
            (
                now,
                actor,
                reason,
                row["event_id"],
            ),
        )

        if cursor.rowcount != 1:
            raise IncidentLifecycleConflict(
                "Incident changed concurrently"
            )

        connection.execute(
            """
            INSERT INTO incident_lifecycle_audit_logs
            (event_id, from_status, to_status,
             actor, reason, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                row["event_id"],
                "OPEN",
                "CLOSED",
                actor,
                reason,
                now,
            ),
        )

        return {
            "event_id": row["event_id"],
            "incident_id": row["incident_id"],
            "incident_status": "CLOSED",
            "recovery_status": row["status"],
            "closed_at": now,
            "closed_by": actor,
            "close_reason": reason,
        }


def get_incident_lifecycle_history(incident_id: str) -> list[dict] | None:
    """Return lifecycle audit history, or None if incident does not exist."""

    if not incident_id or not incident_id.strip():
        raise ValueError("incident_id is required")

    with get_connection() as connection:
        event = connection.execute(
            """
            SELECT event_id
            FROM recovery_events
            WHERE incident_id = ?
            """,
            (incident_id,),
        ).fetchone()

        if event is None:
            return None

        rows = connection.execute(
            """
            SELECT id, event_id, from_status, to_status,
                   actor, reason, created_at
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
            ORDER BY id ASC
            """,
            (event["event_id"],),
        ).fetchall()

    return [dict(row) for row in rows]
