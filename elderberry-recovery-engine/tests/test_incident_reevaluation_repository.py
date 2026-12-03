"""Tests for fail-closed incident HOLD reevaluation."""

from uuid import uuid4

import pytest

from app.db import database
from app.db.database import init_db
from app.db.incident_reevaluation_repository import (
    IncidentReevaluationConflict,
    get_incident_reevaluation_history,
    reevaluate_incident_guarded,
)


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "reevaluation_test.db",
    )
    init_db()


def create_incident(status="HOLD", incident_status="OPEN"):
    event_id = str(uuid4())
    incident_id = f"inc-{uuid4()}"

    with database.get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_events
            (event_id, incident_id, failure_type, source,
             detected_at, description, status, reason,
             incident_status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                incident_id,
                "SITE_OUTAGE",
                "test",
                "2026-11-20T15:00:00+09:00",
                "Reevaluation repository test",
                status,
                "Original recovery reason",
                incident_status,
            ),
        )

    return event_id, incident_id


def get_state(event_id):
    with database.get_connection() as connection:
        row = connection.execute(
            """
            SELECT status, reason, incident_status
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()
        return dict(row)


def get_log_count():
    with database.get_connection() as connection:
        return connection.execute(
            "SELECT COUNT(*) FROM incident_reevaluation_logs"
        ).fetchone()[0]


def test_open_hold_records_reevaluation(isolated_db):
    event_id, incident_id = create_incident()
    before = get_state(event_id)

    result = reevaluate_incident_guarded(
        incident_id,
        actor="admin",
    )

    assert result["event_id"] == event_id
    assert result["incident_id"] == incident_id
    assert result["result"] == "HOLD"
    assert result["recovery_status"] == "HOLD"
    assert result["actor"] == "admin"
    assert "Trusted infrastructure" in result["reason"]
    assert result["created_at"]
    assert get_state(event_id) == before
    assert get_log_count() == 1


def test_closed_incident_is_blocked(isolated_db):
    _, incident_id = create_incident(
        incident_status="CLOSED"
    )

    with pytest.raises(
        IncidentReevaluationConflict,
        match="not OPEN",
    ):
        reevaluate_incident_guarded(incident_id, "admin")

    assert get_log_count() == 0


def test_non_hold_recovery_is_blocked(isolated_db):
    _, incident_id = create_incident(status="RECOVERING")

    with pytest.raises(
        IncidentReevaluationConflict,
        match="not HOLD",
    ):
        reevaluate_incident_guarded(incident_id, "admin")

    assert get_log_count() == 0


def test_active_execution_lock_is_blocked(isolated_db):
    event_id, incident_id = create_incident()

    with database.get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_execution_locks
            (lock_name, event_id, acquired_at)
            VALUES (?, ?, ?)
            """,
            (
                "GLOBAL_RECOVERY",
                event_id,
                "2026-11-20T15:00:00+09:00",
            ),
        )

    with pytest.raises(
        IncidentReevaluationConflict,
        match="lock is active",
    ):
        reevaluate_incident_guarded(incident_id, "admin")

    assert get_log_count() == 0


def test_unknown_incident_is_blocked(isolated_db):
    with pytest.raises(
        IncidentReevaluationConflict,
        match="not found",
    ):
        reevaluate_incident_guarded("unknown-incident", "admin")

    assert get_log_count() == 0


@pytest.mark.parametrize(
    "incident_id, actor",
    [
        ("", "admin"),
        ("   ", "admin"),
        ("inc-test", ""),
        ("inc-test", "   "),
    ],
)
def test_invalid_input_is_rejected(
    isolated_db,
    incident_id,
    actor,
):
    with pytest.raises(ValueError):
        reevaluate_incident_guarded(incident_id, actor)

    assert get_log_count() == 0


def test_repeated_reevaluation_preserves_state(isolated_db):
    event_id, incident_id = create_incident()
    before = get_state(event_id)

    first = reevaluate_incident_guarded(incident_id, "admin")
    second = reevaluate_incident_guarded(incident_id, "admin")

    assert first["id"] != second["id"]
    assert first["result"] == second["result"] == "HOLD"
    assert get_state(event_id) == before
    assert get_log_count() == 2


def test_history_is_ordered(isolated_db):
    _, incident_id = create_incident()

    first = reevaluate_incident_guarded(incident_id, "admin-a")
    second = reevaluate_incident_guarded(incident_id, "admin-b")

    history = get_incident_reevaluation_history(incident_id)

    assert len(history) == 2
    assert [item["id"] for item in history] == [
        first["id"],
        second["id"],
    ]
    assert [item["actor"] for item in history] == [
        "admin-a",
        "admin-b",
    ]


def test_unknown_incident_history_returns_none(isolated_db):
    assert (
        get_incident_reevaluation_history("unknown-incident")
        is None
    )
