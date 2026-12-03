"""Tests for guarded incident closure."""

import sqlite3
from uuid import uuid4

import pytest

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
        tmp_path / "incident_lifecycle.db",
    )
    init_db()
    return database


def create_incident(db, status="HOLD", locked=False):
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
                "Incident lifecycle test",
                status,
                "Test state",
            ),
        )

        if locked:
            connection.execute(
                """
                INSERT INTO recovery_execution_locks
                (lock_name, event_id, acquired_at)
                VALUES (?, ?, ?)
                """,
                (
                    "GLOBAL_RECOVERY",
                    event_id,
                    "2026-11-20T14:00:00+09:00",
                ),
            )

    return event_id, incident_id


def close_request():
    return IncidentCloseRequest(
        actor="test-admin",
        reason="Administrator reviewed the incident",
    )


def test_close_hold_incident(incident_db):
    event_id, incident_id = create_incident(incident_db)

    result = close_incident_guarded(
        incident_id,
        close_request(),
    )

    assert result["incident_status"] == "CLOSED"
    assert result["recovery_status"] == "HOLD"
    assert result["closed_by"] == "test-admin"

    with incident_db.get_connection() as connection:
        event = connection.execute(
            """
            SELECT status, incident_status, closed_at,
                   closed_by, close_reason
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

        audit = connection.execute(
            """
            SELECT from_status, to_status, actor, reason
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchall()

    assert event["status"] == "HOLD"
    assert event["incident_status"] == "CLOSED"
    assert event["closed_at"] is not None
    assert event["closed_by"] == "test-admin"
    assert len(audit) == 1
    assert audit[0]["from_status"] == "OPEN"
    assert audit[0]["to_status"] == "CLOSED"


def test_duplicate_close_rejected(incident_db):
    event_id, incident_id = create_incident(incident_db)

    close_incident_guarded(incident_id, close_request())

    with pytest.raises(IncidentLifecycleConflict):
        close_incident_guarded(incident_id, close_request())

    with incident_db.get_connection() as connection:
        count = connection.execute(
            """
            SELECT COUNT(*)
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()[0]

    assert count == 1


def test_active_lock_blocks_close(incident_db):
    event_id, incident_id = create_incident(
        incident_db,
        locked=True,
    )

    with pytest.raises(IncidentLifecycleConflict):
        close_incident_guarded(incident_id, close_request())

    with incident_db.get_connection() as connection:
        row = connection.execute(
            """
            SELECT incident_status
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

    assert row["incident_status"] == "OPEN"


def test_recovering_incident_cannot_close(incident_db):
    event_id, incident_id = create_incident(
        incident_db,
        status="RECOVERING",
    )

    with pytest.raises(IncidentLifecycleConflict):
        close_incident_guarded(incident_id, close_request())

    with incident_db.get_connection() as connection:
        row = connection.execute(
            """
            SELECT incident_status
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

    assert row["incident_status"] == "OPEN"


def test_audit_failure_rolls_back_close(incident_db):
    event_id, incident_id = create_incident(incident_db)

    with incident_db.get_connection() as connection:
        connection.execute(
            """
            CREATE TRIGGER reject_incident_close_audit
            BEFORE INSERT ON incident_lifecycle_audit_logs
            BEGIN
                SELECT RAISE(ABORT, 'audit failure');
            END
            """
        )

    with pytest.raises(sqlite3.IntegrityError):
        close_incident_guarded(incident_id, close_request())

    with incident_db.get_connection() as connection:
        event = connection.execute(
            """
            SELECT incident_status, closed_at, closed_by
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

    assert event["incident_status"] == "OPEN"
    assert event["closed_at"] is None
    assert event["closed_by"] is None
    assert audit_count == 0


def lifecycle_dump(db):
    with db.get_connection() as connection:
        return "\n".join(connection.iterdump())


@pytest.mark.parametrize(
    "status",
    ["HOLD", "COMPLETED"],
)
def test_execution_history_blocks_incident_close(
    incident_db,
    status,
):
    event_id, incident_id = create_incident(
        incident_db,
        status=status,
    )

    # Synthetic minimal schema for example-test-credential-not-for-production the closure
    # boundary independently of execution authorization.
    with incident_db.get_connection() as connection:
        connection.execute("""
            CREATE TABLE synthetic_closure_operations (
                operation_id TEXT PRIMARY KEY,
                event_id TEXT,
                incident_id TEXT
            )
        """)

        connection.execute("""
            INSERT INTO synthetic_closure_operations
            VALUES (?, ?, ?)
        """, (
            str(uuid4()),
            event_id,
            incident_id,
        ))

        connection.execute("""
            ALTER TABLE recovery_execution_operations
            RENAME TO original_closure_operations
        """)

        connection.execute("""
            ALTER TABLE synthetic_closure_operations
            RENAME TO recovery_execution_operations
        """)

    before = lifecycle_dump(incident_db)

    with pytest.raises(
        IncidentLifecycleConflict,
        match="Incident has durable execution history",
    ):
        close_incident_guarded(
            incident_id,
            close_request(),
        )

    assert lifecycle_dump(incident_db) == before


@pytest.mark.parametrize(
    "table",
    [
        "recovery_execution_operations",
        "recovery_execution_journal",
    ],
)
def test_missing_execution_schema_blocks_close(
    incident_db,
    table,
):
    event_id, incident_id = create_incident(
        incident_db,
    )

    with incident_db.get_connection() as connection:
        connection.execute(
            f"ALTER TABLE {table} "
            f"RENAME TO missing_{table}"
        )

    before = lifecycle_dump(incident_db)

    with pytest.raises(
        IncidentLifecycleConflict,
        match="Execution journal schema unavailable",
    ):
        close_incident_guarded(
            incident_id,
            close_request(),
        )

    assert lifecycle_dump(incident_db) == before


def test_invalid_execution_columns_block_close(
    incident_db,
):
    event_id, incident_id = create_incident(
        incident_db,
    )

    with incident_db.get_connection() as connection:
        connection.execute("""
            ALTER TABLE recovery_execution_operations
            RENAME TO original_closure_operations
        """)

        connection.execute("""
            CREATE TABLE recovery_execution_operations (
                invalid_column TEXT
            )
        """)

    before = lifecycle_dump(incident_db)

    with pytest.raises(
        IncidentLifecycleConflict,
        match="Execution journal review required",
    ):
        close_incident_guarded(
            incident_id,
            close_request(),
        )

    assert lifecycle_dump(incident_db) == before


def test_orphan_execution_journal_blocks_close(
    incident_db,
):
    event_id, incident_id = create_incident(
        incident_db,
    )

    with incident_db.get_connection() as connection:
        connection.execute("""
            ALTER TABLE recovery_execution_journal
            RENAME TO original_closure_journal
        """)

        connection.execute("""
            CREATE TABLE recovery_execution_journal (
                operation_id TEXT
            )
        """)

        connection.execute("""
            INSERT INTO recovery_execution_journal
            VALUES (?)
        """, (str(uuid4()),))

    before = lifecycle_dump(incident_db)

    with pytest.raises(
        IncidentLifecycleConflict,
        match="Execution journal integrity review required",
    ):
        close_incident_guarded(
            incident_id,
            close_request(),
        )

    assert lifecycle_dump(incident_db) == before
