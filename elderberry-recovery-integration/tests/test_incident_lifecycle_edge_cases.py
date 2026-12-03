"""Incident lifecycle edge cases and concurrency tests."""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.db import database
from app.db.database import init_db
from app.db.incident_repository import (
    IncidentLifecycleConflict,
    close_incident_guarded,
)
from app.models.incident import IncidentCloseRequest


@pytest.fixture
def incident_db(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "incident_edge_cases.db",
    )
    init_db()
    return database


def create_hold_incident(db):
    event_id = str(uuid4())
    incident_id = f"inc-{uuid4()}"

    with db.get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_events
            (event_id, incident_id, failure_type,
             source, detected_at, description, status, reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                incident_id,
                "SITE_OUTAGE",
                "test",
                "2026-11-20T14:00:00+09:00",
                "Edge case test",
                "HOLD",
                "Safety gate blocked recovery",
            ),
        )

    return event_id, incident_id


def request():
    return IncidentCloseRequest(
        actor="test-admin",
        reason="Reviewed and closed",
    )


def test_unknown_incident_rejected(incident_db):
    with pytest.raises(IncidentLifecycleConflict):
        close_incident_guarded(
            "inc-does-not-exist",
            request(),
        )


def test_blank_actor_or_reason_rejected():
    for actor, reason in (
        ("", "Valid reason"),
        ("admin", ""),
        ("   ", "Valid reason"),
        ("admin", "   "),
    ):
        with pytest.raises(ValidationError):
            IncidentCloseRequest(
                actor=actor,
                reason=reason,
            )


def test_concurrent_close_only_one_succeeds(incident_db):
    event_id, incident_id = create_hold_incident(incident_db)

    def attempt_close(index):
        try:
            close_incident_guarded(
                incident_id,
                IncidentCloseRequest(
                    actor=f"admin-{index}",
                    reason="Concurrent close test",
                ),
            )
            return "success"
        except IncidentLifecycleConflict:
            return "conflict"

    with ThreadPoolExecutor(max_workers=10) as executor:
        results = list(
            executor.map(attempt_close, range(10))
        )

    assert results.count("success") == 1
    assert results.count("conflict") == 9

    with incident_db.get_connection() as connection:
        event = connection.execute(
            """
            SELECT incident_status, status
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

        audit_count = connection.execute(
            """
            SELECT COUNT(*)
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()[0]

    assert event["incident_status"] == "CLOSED"
    assert event["status"] == "HOLD"
    assert audit_count == 1


def test_close_preserves_recovery_audit_history(incident_db):
    event_id, incident_id = create_hold_incident(incident_db)

    with incident_db.get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_audit_logs
            (event_id, from_status, to_status, reason, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                event_id,
                "VALIDATING",
                "HOLD",
                "Safety gate denied",
                "2026-11-20T14:00:00+09:00",
            ),
        )

    close_incident_guarded(incident_id, request())

    with incident_db.get_connection() as connection:
        rows = connection.execute(
            """
            SELECT from_status, to_status, reason
            FROM recovery_audit_logs
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchall()

    assert len(rows) == 1
    assert rows[0]["from_status"] == "VALIDATING"
    assert rows[0]["to_status"] == "HOLD"
    assert rows[0]["reason"] == "Safety gate denied"
