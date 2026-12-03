"""Failure injection tests for recovery reservation."""

from contextlib import closing
from datetime import datetime, timezone
import sqlite3

import pytest

from app.db import database
from app.db import recovery_reservation_repository as repository
from app.db.recovery_reservation_repository import (
    ReservationStatus,
    reserve_recovery_execution,
)


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    db_path = tmp_path / "rollback-test.db"

    monkeypatch.setattr(
        database,
        "DB_PATH",
        str(db_path),
    )

    assert not db_path.exists()

    database.init_db()

    assert db_path.is_file()

    return db_path


def seed_event(index=1):
    event_id = f"rollback-event-{index}"
    incident_id = f"rollback-incident-{index}"

    with closing(database.get_connection()) as connection:
        with connection:
            connection.execute(
                """
                INSERT INTO recovery_events
                    (event_id, incident_id, failure_type,
                     source, detected_at, description,
                     status, reason, incident_status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    incident_id,
                    "SITE_OUTAGE",
                    "rollback-unit-test",
                    datetime.now(timezone.utc).isoformat(),
                    "Synthetic rollback event",
                    "VALIDATING",
                    "Synthetic validation",
                    "OPEN",
                ),
            )

    return event_id, incident_id


def snapshot():
    with closing(database.get_connection()) as connection:
        return {
            table: [
                tuple(row)
                for row in connection.execute(
                    f"SELECT * FROM {table} ORDER BY rowid"
                ).fetchall()
            ]
            for table in (
                "recovery_events",
                "recovery_execution_locks",
                "recovery_audit_logs",
                "recovery_notifications",
            )
        }


def install_failure_trigger(stage):
    statements = {
        "lock": """
            CREATE TRIGGER test_reservation_failure
            BEFORE INSERT ON recovery_execution_locks
            BEGIN
                SELECT RAISE(ABORT, 'Injected lock failure');
            END
        """,
        "audit": """
            CREATE TRIGGER test_reservation_failure
            BEFORE INSERT ON recovery_audit_logs
            BEGIN
                SELECT RAISE(ABORT, 'Injected audit failure');
            END
        """,
        "after_audit": """
            CREATE TRIGGER test_reservation_failure
            AFTER INSERT ON recovery_audit_logs
            BEGIN
                SELECT RAISE(FAIL, 'Injected post-audit failure');
            END
        """,
    }

    with closing(database.get_connection()) as connection:
        with connection:
            connection.execute(statements[stage])


def remove_failure_trigger():
    with closing(database.get_connection()) as connection:
        with connection:
            connection.execute(
                "DROP TRIGGER test_reservation_failure"
            )


def assert_failed_without_changes(request):
    before = snapshot()

    with pytest.raises(
        sqlite3.IntegrityError,
        match="Injected",
    ):
        reserve_recovery_execution(*request)

    assert snapshot() == before


def test_lock_insert_failure_rolls_back(isolated_db):
    request = seed_event()

    install_failure_trigger("lock")

    assert_failed_without_changes(request)


def test_audit_insert_failure_rolls_back_lock(isolated_db):
    request = seed_event()

    install_failure_trigger("audit")

    assert_failed_without_changes(request)


def test_post_audit_failure_rolls_back_all_changes(
    isolated_db,
):
    request = seed_event()

    install_failure_trigger("after_audit")

    assert_failed_without_changes(request)


def test_existing_events_are_preserved(isolated_db):
    request = seed_event(1)

    seed_event(2)
    seed_event(3)

    install_failure_trigger("audit")

    before = snapshot()

    assert_failed_without_changes(request)

    assert snapshot() == before
    assert len(before["recovery_events"]) == 3


def test_retry_after_rollback_succeeds(isolated_db):
    request = seed_event()

    install_failure_trigger("audit")

    assert_failed_without_changes(request)

    remove_failure_trigger()

    result = reserve_recovery_execution(*request)

    assert result.status == ReservationStatus.RESERVED

    after = snapshot()

    assert len(after["recovery_execution_locks"]) == 1
    assert len(after["recovery_audit_logs"]) == 1


def test_other_event_can_reserve_after_rollback(
    isolated_db,
):
    first = seed_event(1)
    second = seed_event(2)

    install_failure_trigger("audit")

    assert_failed_without_changes(first)

    remove_failure_trigger()

    result = reserve_recovery_execution(*second)

    assert result.status == ReservationStatus.RESERVED
    assert result.event_id == second[0]

    with closing(database.get_connection()) as connection:
        lock = connection.execute(
            """
            SELECT event_id
            FROM recovery_execution_locks
            """
        ).fetchone()

    assert lock["event_id"] == second[0]


def test_connection_failure_preserves_database(
    isolated_db,
    monkeypatch,
):
    request = seed_event()

    before = snapshot()

    def fail_connection():
        raise sqlite3.OperationalError(
            "Injected connection failure"
        )

    monkeypatch.setattr(
        repository,
        "get_connection",
        fail_connection,
    )

    with pytest.raises(
        sqlite3.OperationalError,
        match="Injected connection failure",
    ):
        reserve_recovery_execution(*request)

    assert snapshot() == before


def test_failure_before_commit_rolls_back(
    isolated_db,
    monkeypatch,
):
    request = seed_event()

    before = snapshot()

    class CommitFailureConnection:
        def __init__(self, connection):
            self.connection = connection

        def __enter__(self):
            self.connection.__enter__()
            return self

        def __exit__(self, exc_type, exc, traceback):
            if exc_type is None:
                self.connection.rollback()

                raise sqlite3.OperationalError(
                    "Injected pre-commit failure"
                )

            return self.connection.__exit__(
                exc_type,
                exc,
                traceback,
            )

        def execute(self, *args, **kwargs):
            return self.connection.execute(
                *args,
                **kwargs,
            )

        def close(self):
            self.connection.close()

    def connection_factory():
        return CommitFailureConnection(
            database.get_connection()
        )

    monkeypatch.setattr(
        repository,
        "get_connection",
        connection_factory,
    )

    with pytest.raises(
        sqlite3.OperationalError,
        match="Injected pre-commit failure",
    ):
        reserve_recovery_execution(*request)

    assert snapshot() == before
