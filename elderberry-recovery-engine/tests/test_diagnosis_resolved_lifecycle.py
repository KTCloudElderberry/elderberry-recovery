import sqlite3
from uuid import uuid4

import pytest

from app.db import database
from app.db.database import init_db
from app.db.recovery_query_repository import (
    save_followup_diagnosis_event,
)

DETECTED = "2026-11-27T03:41:04+00:00"
RESOLVED = "2026-11-27T03:50:14+00:00"


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database, "DB_PATH",
        tmp_path / "resolved_lifecycle.db",
    )
    init_db()
    return database


def create(db, status="HOLD", locked=False):
    event = str(uuid4())
    incident = str(uuid4())

    with db.get_connection() as conn:
        conn.execute(
            """
            INSERT INTO recovery_events
            (event_id, incident_id, failure_type,
             source, detected_at, status)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                event, incident, "SITE_OUTAGE",
                "diagnosis-engine", DETECTED, status,
            ),
        )

        conn.execute(
            """
            INSERT INTO diagnosis_event_history
            (external_event_id, incident_id,
             recovery_event_id, failure_type,
             source, detected_at, status)
            VALUES (?, ?, ?, ?, ?, ?, 'firing')
            """,
            (
                str(uuid4()), incident, event,
                "SITE_OUTAGE", "diagnosis-engine",
                DETECTED,
            ),
        )

        if locked:
            conn.execute(
                """
                INSERT INTO recovery_execution_locks
                (lock_name, event_id, acquired_at)
                VALUES ('GLOBAL_RECOVERY', ?, ?)
                """,
                (event, DETECTED),
            )

    return event, incident


def deliver(incident, external):
    return save_followup_diagnosis_event(
        external,
        incident,
        "SITE_OUTAGE",
        "diagnosis-engine",
        DETECTED,
        {
            "status": "resolved",
            "resolved_at": RESOLVED,
            "payload_sha256": "a" * 64,
        },
    )


def state(db, event):
    with db.get_connection() as conn:
        row = conn.execute(
            """
            SELECT * FROM recovery_events
            WHERE event_id = ?
            """,
            (event,),
        ).fetchone()

        audit = conn.execute(
            """
            SELECT COUNT(*)
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
            """,
            (event,),
        ).fetchone()[0]

        history = conn.execute(
            """
            SELECT COUNT(*)
            FROM diagnosis_event_history
            WHERE recovery_event_id = ?
              AND status = 'resolved'
            """,
            (event,),
        ).fetchone()[0]

    return dict(row), audit, history


def test_new_resolution_preserves_hold(db):
    event, incident = create(db)
    other, _ = create(db)
    before = state(db, event)[0]
    other_before = state(db, other)

    result, _ = deliver(incident, str(uuid4()))

    row, audit, history = state(db, event)

    assert result == "created"
    assert row == before
    assert row["incident_status"] == "OPEN"
    assert row["status"] == "HOLD"
    assert row["closed_at"] is None
    assert row["closed_by"] is None
    assert audit == 0
    assert history == 1
    assert state(db, other) == other_before


def test_duplicate_is_idempotent(db):
    event, incident = create(db)
    external = str(uuid4())

    deliver(incident, external)
    before = state(db, event)

    result, _ = deliver(incident, external)

    assert result == "duplicate"
    assert state(db, event) == before


@pytest.mark.parametrize(
    "status",
    ["DETECTED", "VALIDATING", "RECOVERING", "VERIFYING"],
)
def test_active_recovery_blocks_close(db, status):
    event, incident = create(db, status=status)

    deliver(incident, str(uuid4()))

    row, audit, history = state(db, event)

    assert row["incident_status"] == "OPEN"
    assert row["status"] == status
    assert audit == 0
    assert history == 1


def test_resolution_preserves_execution_lock(db):
    event, incident = create(db, locked=True)
    external = str(uuid4())
    before = state(db, event)[0]

    with db.get_connection() as conn:
        lock_before = dict(conn.execute(
            "SELECT * FROM recovery_execution_locks "
            "WHERE event_id = ?", (event,)
        ).fetchone())

    assert deliver(incident, external)[0] == "created"
    assert deliver(incident, external)[0] == "duplicate"

    row, audit, history = state(db, event)

    assert row == before
    assert row["incident_status"] == "OPEN"
    assert audit == 0
    assert history == 1

    with db.get_connection() as conn:
        lock_after = dict(conn.execute(
            "SELECT * FROM recovery_execution_locks "
            "WHERE event_id = ?", (event,)
        ).fetchone())

    assert lock_after == lock_before


@pytest.mark.parametrize("locked", [False, True])
def test_duplicate_resolution_never_closes_incident(db, locked):
    event, incident = create(db, locked=locked)
    external = str(uuid4())

    assert deliver(incident, external)[0] == "created"
    before = state(db, event)

    if locked:
        with db.get_connection() as conn:
            conn.execute(
                "DELETE FROM recovery_execution_locks "
                "WHERE event_id = ?", (event,)
            )

    assert deliver(incident, external)[0] == "duplicate"
    assert state(db, event) == before

    row, audit, history = before

    assert row["incident_status"] == "OPEN"
    assert row["status"] == "HOLD"
    assert audit == 0
    assert history == 1


def test_unknown_resolution_rejected(db):
    event, incident = create(db)
    before = state(db, event)

    result, existing = deliver(
        str(uuid4()), str(uuid4())
    )

    assert result == "not_found"
    assert existing is None
    assert state(db, event) == before


def test_resolution_history_failure_rolls_back(db):
    event, incident = create(db)
    before = state(db, event)

    with db.get_connection() as conn:
        conn.execute(
            """
            CREATE TRIGGER reject_resolution_history
            BEFORE INSERT ON diagnosis_event_history
            WHEN NEW.status = 'resolved'
            BEGIN
                SELECT RAISE(ABORT, 'history failure');
            END
            """
        )

    with pytest.raises(sqlite3.IntegrityError):
        deliver(incident, str(uuid4()))

    assert state(db, event) == before
