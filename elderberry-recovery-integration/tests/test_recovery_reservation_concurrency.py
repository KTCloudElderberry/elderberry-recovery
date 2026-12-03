"""Concurrent and duplicate recovery reservation tests."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from threading import Barrier

import pytest

from app.core.incident_guard import (
    acquire_recovery_lock,
    release_recovery_lock,
)
from app.db import database
from app.db.recovery_reservation_repository import (
    ReservationStatus,
    reserve_recovery_execution,
)


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    db_path = tmp_path / "concurrency-test.db"

    monkeypatch.setattr(
        database,
        "DB_PATH",
        str(db_path),
    )

    assert not db_path.exists()

    database.init_db()

    assert db_path.is_file()

    return db_path


def seed_event(index):
    event_id = f"concurrent-event-{index}"
    incident_id = f"concurrent-incident-{index}"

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
                    "concurrency-unit-test",
                    datetime.now(timezone.utc).isoformat(),
                    "Synthetic concurrent event",
                    "VALIDATING",
                    "Synthetic validation",
                    "OPEN",
                ),
            )

    return event_id, incident_id


def read_locks():
    with closing(database.get_connection()) as connection:
        return [
            dict(row)
            for row in connection.execute(
                """
                SELECT lock_name, event_id, acquired_at
                FROM recovery_execution_locks
                """
            ).fetchall()
        ]


def read_audits():
    with closing(database.get_connection()) as connection:
        return [
            dict(row)
            for row in connection.execute(
                """
                SELECT event_id, from_status, to_status,
                       reason, created_at
                FROM recovery_audit_logs
                ORDER BY id
                """
            ).fetchall()
        ]


def read_events():
    with closing(database.get_connection()) as connection:
        return [
            tuple(row)
            for row in connection.execute(
                """
                SELECT *
                FROM recovery_events
                ORDER BY event_id
                """
            ).fetchall()
        ]


def run_concurrently(requests):
    barrier = Barrier(len(requests))

    def worker(request):
        barrier.wait(timeout=10)

        return reserve_recovery_execution(
            request[0],
            request[1],
        )

    with ThreadPoolExecutor(
        max_workers=len(requests)
    ) as executor:
        futures = [
            executor.submit(worker, request)
            for request in requests
        ]

        return [
            future.result(timeout=20)
            for future in futures
        ]


def assert_single_reservation(results):
    reserved = [
        result
        for result in results
        if result.status == ReservationStatus.RESERVED
    ]

    blocked = [
        result
        for result in results
        if result.status == ReservationStatus.BLOCKED
    ]

    assert len(reserved) == 1
    assert len(blocked) == len(results) - 1

    winner = reserved[0]

    locks = read_locks()
    audits = read_audits()

    assert len(locks) == 1
    assert locks[0]["lock_name"] == "GLOBAL_RECOVERY"
    assert locks[0]["event_id"] == winner.event_id

    assert len(audits) == 1
    assert audits[0]["event_id"] == winner.event_id
    assert audits[0]["from_status"] == "VALIDATING"
    assert audits[0]["to_status"] == "VALIDATING"

    return winner


def test_duplicate_sequential_request(isolated_db):
    request = seed_event(1)

    first = reserve_recovery_execution(*request)

    locks_before = read_locks()
    audits_before = read_audits()
    events_before = read_events()

    second = reserve_recovery_execution(*request)

    assert first.status == ReservationStatus.RESERVED
    assert second.status == ReservationStatus.BLOCKED
    assert second.reason == "Recovery already reserved"

    assert read_locks() == locks_before
    assert read_audits() == audits_before
    assert read_events() == events_before


def test_different_sequential_requests(isolated_db):
    first_request = seed_event(1)
    second_request = seed_event(2)

    results = [
        reserve_recovery_execution(*first_request),
        reserve_recovery_execution(*second_request),
    ]

    winner = assert_single_reservation(results)

    assert winner.event_id == first_request[0]


@pytest.mark.parametrize("workers", [2, 4, 8])
def test_concurrent_same_event(
    isolated_db,
    workers,
):
    request = seed_event(1)

    events_before = read_events()

    results = run_concurrently(
        [request] * workers
    )

    winner = assert_single_reservation(results)

    assert winner.event_id == request[0]
    assert read_events() == events_before


@pytest.mark.parametrize("workers", [2, 4, 8])
def test_concurrent_different_events(
    isolated_db,
    workers,
):
    requests = [
        seed_event(index)
        for index in range(workers)
    ]

    events_before = read_events()

    results = run_concurrently(requests)

    winner = assert_single_reservation(results)

    assert winner.event_id in {
        request[0]
        for request in requests
    }

    assert read_events() == events_before


def test_existing_global_lock_is_preserved(
    isolated_db,
):
    owner = seed_event(1)
    challenger = seed_event(2)

    assert acquire_recovery_lock(owner[0]) is True

    locks_before = read_locks()
    audits_before = read_audits()
    events_before = read_events()

    result = reserve_recovery_execution(*challenger)

    assert result.status == ReservationStatus.BLOCKED

    assert read_locks() == locks_before
    assert read_audits() == audits_before
    assert read_events() == events_before


def test_existing_release_guard_is_preserved(
    isolated_db,
):
    request = seed_event(1)

    result = reserve_recovery_execution(*request)

    assert result.status == ReservationStatus.RESERVED

    locks_before = read_locks()
    audits_before = read_audits()

    assert release_recovery_lock(request[0]) is False

    assert read_locks() == locks_before
    assert read_audits() == audits_before
