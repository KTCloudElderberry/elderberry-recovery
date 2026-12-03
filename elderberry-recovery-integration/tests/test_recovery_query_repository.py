"""Tests for read-only recovery queries using an isolated SQLite database."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.db import database
from app.db.database import init_db
from app.db.recovery_query_repository import (
    get_recovery_event,
    get_recovery_history,
    list_recovery_events,
)
from app.db.repository import save_recovery_guarded
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryState, RecoveryStatus


@pytest.fixture(autouse=True)
def isolated_database(tmp_path, monkeypatch):
    monkeypatch.setattr(database, "DB_PATH", tmp_path / "query_test.db")
    init_db()


def create_event(source="test-source"):
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source=source,
        detected_at=datetime.now(timezone.utc),
        description="Test failure",
    )
    history = [
        RecoveryState(event_id=str(event.event_id), status=RecoveryStatus.DETECTED),
        RecoveryState(event_id=str(event.event_id), status=RecoveryStatus.VALIDATING),
        RecoveryState(
            event_id=str(event.event_id),
            status=RecoveryStatus.HOLD,
            reason="Safety verification required",
        ),
    ]
    save_recovery_guarded(event, history[-1], history)
    return event


def test_get_recovery_event():
    event = create_event()
    result = get_recovery_event(str(event.event_id))

    assert result is not None
    assert result["event_id"] == str(event.event_id)
    assert result["failure_type"] == FailureType.SITE_OUTAGE.value
    assert result["status"] == RecoveryStatus.HOLD.value


def test_get_missing_recovery_event():
    assert get_recovery_event(str(uuid4())) is None


def test_get_recovery_history():
    event = create_event()
    history = get_recovery_history(str(event.event_id))

    assert [item["to_status"] for item in history] == [
        "DETECTED",
        "VALIDATING",
        "HOLD",
    ]
    assert history[-1]["reason"] == "Safety verification required"


def test_get_missing_recovery_history():
    assert get_recovery_history(str(uuid4())) == []


def test_list_recovery_events():
    first = create_event("first")
    second = create_event("second")

    results = list_recovery_events(limit=1)

    assert len(results) == 1
    assert results[0]["event_id"] == str(second.event_id)

    all_results = list_recovery_events()
    assert len(all_results) == 2
    assert {item["event_id"] for item in all_results} == {
        str(first.event_id),
        str(second.event_id),
    }


@pytest.mark.parametrize("limit", [0, -1, 101])
def test_invalid_list_limit(limit):
    with pytest.raises(ValueError):
        list_recovery_events(limit=limit)
