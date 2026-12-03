"""Worker, dispatcher and SQLite integration tests."""

import pytest

import app.db.database as database
from app.services import notification_dispatcher as dispatcher
from app.services import notification_worker as worker
from tests.test_notification_integration import (
    create_notification,
    get_notification,
)


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "worker_integration.db",
    )
    database.init_db()

    worker.STOP_EVENT.clear()
    yield
    worker.STOP_EVENT.clear()


def test_worker_dispatches_pending_notification(
    isolated_db, monkeypatch
):
    event_id = create_notification()
    calls = []

    def fake_send(notification):
        calls.append(notification["event_id"])
        worker.STOP_EVENT.set()

    monkeypatch.setattr(
        dispatcher,
        "send_discord_notification",
        fake_send,
    )

    worker.run_worker(interval_seconds=1.0)

    row = get_notification(event_id)

    assert calls == [event_id]
    assert row["delivery_status"] == "SENT"
    assert row["attempt_count"] == 1


def test_worker_preserves_sending_notification(
    isolated_db, monkeypatch
):
    from app.db.notification_repository import (
        claim_pending_notification,
    )

    event_id = create_notification()
    claim_pending_notification()

    calls = []

    def fake_dispatch():
        calls.append("dispatch")
        worker.STOP_EVENT.set()
        return dispatcher.dispatch_one_notification()

    monkeypatch.setattr(
        worker,
        "dispatch_one_notification",
        fake_dispatch,
    )

    worker.run_worker(interval_seconds=1.0)

    row = get_notification(event_id)

    assert calls == ["dispatch"]
    assert row["delivery_status"] == "SENDING"
    assert row["attempt_count"] == 0
