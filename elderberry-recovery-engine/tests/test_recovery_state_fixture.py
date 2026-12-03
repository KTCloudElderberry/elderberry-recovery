from pathlib import Path

import pytest

import app.db.database as database
from app.core.incident_guard import get_recovery_lock
from app.db.repository import (
    get_recovery_state,
    save_recovery_guarded,
)
from app.models.recovery import RecoveryStatus
from tests.recovery_state_fixture import (
    require_isolated_test_db,
    seed_verifying_state,
)
from tests.test_incident_guard_integration import make_recovery


def test_production_database_is_rejected(monkeypatch):
    production = Path(__file__).resolve().parents[1] / "recovery.db"
    monkeypatch.setattr(database, "DB_PATH", production)

    with pytest.raises(RuntimeError, match="Production"):
        require_isolated_test_db()


def test_non_pytest_database_is_rejected(tmp_path, monkeypatch):
    outside = Path("/tmp/elderberry_fixture_non_pytest.db")
    monkeypatch.setattr(database, "DB_PATH", outside)

    with pytest.raises(RuntimeError, match="pytest"):
        require_isolated_test_db()


def test_fixture_creates_verifying_state_and_preserves_lock(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "fixture_test.db"
    monkeypatch.setattr(database, "DB_PATH", db_path)
    database.init_db()

    event, state, history = make_recovery()
    save_recovery_guarded(event, state, history)

    event_id = str(event.event_id)

    with database.get_connection() as connection:
        before = connection.execute(
            """
            SELECT COUNT(*) AS count
            FROM recovery_audit_logs
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()["count"]

    seed_verifying_state(event_id)

    updated = get_recovery_state(event_id)

    assert updated.status == RecoveryStatus.VERIFYING

    with database.get_connection() as connection:
        after = connection.execute(
            """
            SELECT COUNT(*) AS count
            FROM recovery_audit_logs
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()["count"]

    assert after == before + 2

    lock = get_recovery_lock()
    assert lock is not None
    assert lock["event_id"] == event_id
