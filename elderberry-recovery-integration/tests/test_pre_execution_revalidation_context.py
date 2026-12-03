"""Test revalidation context using temporary SQLite databases."""

from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from app.db import database
from app.core.incident_guard import LOCK_NAME
from app.db.recovery_reservation_repository import (
    ReservationStatus,
    reserve_recovery_execution,
)
from app.models.trusted_safety import (
    SafetyCheckEvidence,
    SafetyCheckStatus,
)
from app.services.trusted_infrastructure_provider import (
    TrustedInfrastructureProvider,
)
from app.services.pre_execution_revalidation import (
    RevalidationPhase,
    RevalidationStatus,
    revalidate_before_execution,
)


EVENT_ID = "revalidation-event-001"
INCIDENT_ID = "revalidation-incident-001"

BEFORE_FENCING = RevalidationPhase.BEFORE_FENCING
BEFORE_PROMOTION = RevalidationPhase.BEFORE_PROMOTION


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    path = tmp_path / "revalidation-context.db"

    assert not path.exists()

    monkeypatch.setattr(
        database,
        "DB_PATH",
        str(path),
    )

    database.init_db()

    assert path.is_file()

    return path


def seed_event(
    event_id=EVENT_ID,
    incident_id=INCIDENT_ID,
    failure_type="SITE_OUTAGE",
    status="VALIDATING",
    incident_status="OPEN",
):
    with closing(database.get_connection()) as connection:
        with connection:
            connection.execute(
                """
                INSERT INTO recovery_events (
                    event_id,
                    incident_id,
                    failure_type,
                    source,
                    detected_at,
                    description,
                    status,
                    reason,
                    incident_status
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    incident_id,
                    failure_type,
                    "isolated-test",
                    datetime.now(timezone.utc).isoformat(),
                    "Synthetic recovery event",
                    status,
                    "Synthetic test state",
                    incident_status,
                ),
            )


def reserve(
    event_id=EVENT_ID,
    incident_id=INCIDENT_ID,
):
    result = reserve_recovery_execution(
        event_id,
        incident_id,
    )

    assert result.status == ReservationStatus.RESERVED

    return result


def execute_fixture_sql(sql, parameters=()):
    """Modify synthetic fixture state only."""

    with closing(database.get_connection()) as connection:
        with connection:
            connection.execute(sql, parameters)


def snapshot():
    tables = (
        "recovery_events",
        "recovery_execution_locks",
        "recovery_audit_logs",
        "recovery_notifications",
        "diagnosis_event_history",
        "incident_lifecycle_audit_logs",
        "incident_reevaluation_logs",
    )

    result = {}

    with closing(database.get_connection()) as connection:
        connection.execute("PRAGMA query_only = ON")

        for table in tables:
            result[table] = [
                tuple(row)
                for row in connection.execute(
                    f"SELECT * FROM {table} ORDER BY rowid"
                ).fetchall()
            ]

    return result


def make_provider(
    fencing_status=SafetyCheckStatus.PASS,
    on_collect=None,
):
    def collector(incident_id):
        return SafetyCheckEvidence(
            status=SafetyCheckStatus.PASS,
            provider="synthetic:test",
            checked_at=datetime.now(timezone.utc),
        )

    def recovery_site(incident_id):
        if on_collect is not None:
            on_collect()

        return collector(incident_id)

    def fencing(incident_id):
        return SafetyCheckEvidence(
            status=fencing_status,
            provider="synthetic:fencing",
            checked_at=datetime.now(timezone.utc),
        )

    return TrustedInfrastructureProvider(
        recovery_site=recovery_site,
        primary_fencing=fencing,
        replication=collector,
        standby_readiness=collector,
    )


def revalidate(
    provider,
    event_id=EVENT_ID,
    incident_id=INCIDENT_ID,
    phase=BEFORE_FENCING,
):
    return revalidate_before_execution(
        event_id=event_id,
        incident_id=incident_id,
        phase=phase,
        provider=provider,
    )


def assert_blocked_without_changes(
    provider,
    reason,
    **kwargs,
):
    before = snapshot()

    result = revalidate(provider, **kwargs)

    assert result.status == RevalidationStatus.BLOCKED
    assert result.reason == reason
    assert snapshot() == before

    return result


def test_valid_reservation_passes(isolated_db):
    seed_event()
    reserve()

    before = snapshot()

    result = revalidate(make_provider())

    assert result.status == RevalidationStatus.PASSED
    assert result.event_id == EVENT_ID
    assert result.phase == BEFORE_FENCING
    assert "execution authority is not granted" in result.reason
    assert snapshot() == before


def test_missing_event_blocked(isolated_db):
    assert_blocked_without_changes(
        make_provider(),
        "Recovery event not found",
    )


def test_incident_mismatch_blocked(isolated_db):
    seed_event()
    reserve()

    assert_blocked_without_changes(
        make_provider(),
        "Incident identifier mismatch",
        incident_id="different-incident",
    )


def test_closed_incident_blocked(isolated_db):
    seed_event(incident_status="CLOSED")

    assert_blocked_without_changes(
        make_provider(),
        "Incident is not open",
    )


def test_unsupported_failure_type_blocked(isolated_db):
    seed_event(
        failure_type="RECOVERY_UNAVAILABLE",
    )

    assert_blocked_without_changes(
        make_provider(),
        "Unsupported failure type",
    )


def test_missing_lock_blocked(isolated_db):
    seed_event()

    assert_blocked_without_changes(
        make_provider(),
        "Recovery does not own the global lock",
    )


def test_other_event_lock_blocked(isolated_db):
    seed_event()

    seed_event(
        event_id="other-event",
        incident_id="other-incident",
    )

    reserve(
        event_id="other-event",
        incident_id="other-incident",
    )

    assert_blocked_without_changes(
        make_provider(),
        "Recovery does not own the global lock",
    )


@pytest.mark.parametrize(
    "status",
    [
        "DETECTED",
        "WAITING_APPROVAL",
        "RECOVERING",
        "VERIFYING",
        "COMPLETED",
        "HOLD",
        "FAILED",
    ],
)
def test_before_fencing_requires_validating(
    isolated_db,
    status,
):
    seed_event()
    reserve()

    execute_fixture_sql(
        """
        UPDATE recovery_events
        SET status = ?
        WHERE event_id = ?
        """,
        (status, EVENT_ID),
    )

    assert_blocked_without_changes(
        make_provider(),
        "Unexpected recovery state for phase",
    )


@pytest.mark.parametrize(
    "status",
    [
        "DETECTED",
        "VALIDATING",
        "WAITING_APPROVAL",
        "VERIFYING",
        "COMPLETED",
        "HOLD",
        "FAILED",
    ],
)
def test_before_promotion_requires_recovering(
    isolated_db,
    status,
):
    seed_event()
    reserve()

    execute_fixture_sql(
        """
        UPDATE recovery_events
        SET status = ?
        WHERE event_id = ?
        """,
        (status, EVENT_ID),
    )

    assert_blocked_without_changes(
        make_provider(),
        "Unexpected recovery state for phase",
        phase=BEFORE_PROMOTION,
    )


def test_promotion_context_passes(isolated_db):
    seed_event()
    reserve()

    # Synthetic fixture only; not a production transition.
    execute_fixture_sql(
        """
        UPDATE recovery_events
        SET status = 'RECOVERING'
        WHERE event_id = ?
        """,
        (EVENT_ID,),
    )

    before = snapshot()

    result = revalidate(
        make_provider(),
        phase=BEFORE_PROMOTION,
    )

    assert result.status == RevalidationStatus.PASSED
    assert result.phase == BEFORE_PROMOTION
    assert snapshot() == before


@pytest.mark.parametrize(
    "timestamp,reason",
    [
        ("", "Lock acquisition timestamp is missing"),
        (
            "invalid-timestamp",
            "Pre-execution safety revalidation failed",
        ),
        (
            "2026-01-01T00:00:00",
            "Lock acquisition timestamp lacks timezone",
        ),
    ],
)
def test_invalid_lock_timestamp_blocked(
    isolated_db,
    timestamp,
    reason,
):
    seed_event()
    reserve()

    execute_fixture_sql(
        """
        UPDATE recovery_execution_locks
        SET acquired_at = ?
        WHERE lock_name = ?
        """,
        (timestamp, LOCK_NAME),
    )

    assert_blocked_without_changes(
        make_provider(),
        reason,
    )


def test_future_lock_timestamp_blocked(isolated_db):
    seed_event()
    reserve()

    future = (
        datetime.now(timezone.utc)
        + timedelta(minutes=5)
    ).isoformat()

    execute_fixture_sql(
        """
        UPDATE recovery_execution_locks
        SET acquired_at = ?
        WHERE lock_name = ?
        """,
        (future, LOCK_NAME),
    )

    assert_blocked_without_changes(
        make_provider(),
        "Lock acquisition timestamp is in the future",
    )


def test_context_change_during_collection_blocked(
    isolated_db,
):
    seed_event()
    reserve()

    def change_lock_timestamp():
        execute_fixture_sql(
            """
            UPDATE recovery_execution_locks
            SET acquired_at = ?
            WHERE lock_name = ?
            """,
            (
                (
                    datetime.now(timezone.utc)
                    - timedelta(seconds=1)
                ).isoformat(),
                LOCK_NAME,
            ),
        )

    result = revalidate(
        make_provider(
            on_collect=change_lock_timestamp,
        )
    )

    assert result.status == RevalidationStatus.BLOCKED
    assert result.reason == (
        "Recovery context changed during revalidation"
    )

    state = snapshot()

    assert len(state["recovery_execution_locks"]) == 1
    assert len(state["recovery_audit_logs"]) == 1
    assert not state["recovery_notifications"]


def test_lock_removed_during_collection_blocked(
    isolated_db,
):
    seed_event()
    reserve()

    def remove_lock():
        execute_fixture_sql(
            """
            DELETE FROM recovery_execution_locks
            WHERE lock_name = ?
            """,
            (LOCK_NAME,),
        )

    result = revalidate(
        make_provider(on_collect=remove_lock)
    )

    assert result.status == RevalidationStatus.BLOCKED
    assert result.reason == (
        "Recovery does not own the global lock"
    )

    assert not snapshot()["recovery_execution_locks"]


def test_state_changed_during_collection_blocked(
    isolated_db,
):
    seed_event()
    reserve()

    def change_state():
        execute_fixture_sql(
            """
            UPDATE recovery_events
            SET status = 'HOLD'
            WHERE event_id = ?
            """,
            (EVENT_ID,),
        )

    result = revalidate(
        make_provider(on_collect=change_state)
    )

    assert result.status == RevalidationStatus.BLOCKED
    assert result.reason == (
        "Unexpected recovery state for phase"
    )

    assert len(snapshot()["recovery_execution_locks"]) == 1


def test_incident_closed_during_collection_blocked(
    isolated_db,
):
    seed_event()
    reserve()

    def close_incident():
        execute_fixture_sql(
            """
            UPDATE recovery_events
            SET incident_status = 'CLOSED'
            WHERE event_id = ?
            """,
            (EVENT_ID,),
        )

    result = revalidate(
        make_provider(on_collect=close_incident)
    )

    assert result.status == RevalidationStatus.BLOCKED
    assert result.reason == "Incident is not open"


def test_invalid_context_does_not_call_provider(
    isolated_db,
):
    calls = []

    provider = make_provider(
        on_collect=lambda: calls.append("called"),
    )

    assert_blocked_without_changes(
        provider,
        "Recovery event not found",
    )

    assert calls == []
