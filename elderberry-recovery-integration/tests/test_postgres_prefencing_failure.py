from datetime import timedelta

import pytest

from app.models.recovery import RecoveryStatus
from app.models.recovery_execution_journal import (
    JournalStatus,
)
from app.services.postgres_prefencing_failure import (
    PreFencingFailureError,
    PreFencingFailureHandler,
)

from test_postgres_atomic_fencing_intent import (
    atomic_context,
)


REASON = "POSTGRES_PREFENCING_TRUST_REVIEW_REQUIRED"


def handler(data):
    return PreFencingFailureHandler(
        connection=data["connection"],
        process_lock=data["lock"],
    )


def arguments(data):
    evidence = data["evidence"]

    return {
        "request": data["request"],
        "attempt_id": evidence.attempt_id,
        "lock_acquired_at": evidence.lock_acquired_at,
        "reason": REASON,
    }


def snapshot(data):
    return tuple(data["connection"].iterdump())


def assert_held(data, result):
    connection = data["connection"]
    request = data["request"]

    row = connection.execute("""
        SELECT status, reason
        FROM main.recovery_events
        WHERE event_id = ?
    """, (request.event_id,)).fetchone()

    assert tuple(row) == ("HOLD", REASON)

    row = connection.execute("""
        SELECT event_id, acquired_at
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
    """).fetchone()

    assert row is not None
    assert row[0] == request.event_id

    from datetime import datetime

    assert (
        datetime.fromisoformat(row[1])
        == data["evidence"].lock_acquired_at
    )

    assert (
        result["state_transition"].status
        is RecoveryStatus.HOLD
    )

    for key in (
        "dispatch_authorized",
        "promotion_authorized",
        "retry_authorized",
        "lock_release_authorized",
    ):
        assert result[key] is False

    assert not connection.in_transaction
    data["lock"].assert_owned()


def test_failure_before_intent(atomic_context):
    data = atomic_context

    result = handler(data).hold(
        **arguments(data)
    )

    assert_held(data, result)

    assert data["journal"].list_locked_operations() == ()

    count = data["connection"].execute("""
        SELECT COUNT(*)
        FROM main.recovery_postgres_trust_evidence
    """).fetchone()[0]

    assert count == 0


def test_failure_after_intent(atomic_context):
    data = atomic_context

    intent = data["service"].record(
        request=data["request"],
        evidence=data["evidence"],
    )

    result = handler(data).hold(
        **arguments(data)
    )

    assert_held(data, result)

    history = data["journal"].get_history(
        intent.operation.operation_id
    )

    assert history[0] == intent
    assert len(history) == 2
    assert history[-1].revision == 1
    assert history[-1].status is JournalStatus.HOLD

    assert data["trust"].load(
        fencing_operation_id=(
            intent.operation.operation_id
        )
    ) == data["evidence"]


def test_duplicate_hold_blocked(atomic_context):
    data = atomic_context

    handler(data).hold(**arguments(data))

    before = snapshot(data)

    with pytest.raises(PreFencingFailureError):
        handler(data).hold(**arguments(data))

    assert snapshot(data) == before


def test_wrong_lock_generation(atomic_context):
    data = atomic_context

    values = arguments(data)
    values["lock_acquired_at"] -= timedelta(seconds=1)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        handler(data).hold(**values)

    assert snapshot(data) == before


def test_conflicting_attempt(atomic_context):
    from uuid import uuid4

    data = atomic_context

    data["service"].record(
        request=data["request"],
        evidence=data["evidence"],
    )

    values = arguments(data)
    values["attempt_id"] = str(uuid4())

    before = snapshot(data)

    with pytest.raises(PreFencingFailureError):
        handler(data).hold(**values)

    assert snapshot(data) == before


@pytest.mark.parametrize(
    "reason",
    ["", " invalid", "invalid\nreason"],
)
def test_invalid_reason(atomic_context, reason):
    data = atomic_context

    values = arguments(data)
    values["reason"] = reason

    before = snapshot(data)

    with pytest.raises(ValueError):
        handler(data).hold(**values)

    assert snapshot(data) == before


def test_active_transaction_blocked(atomic_context):
    data = atomic_context
    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(RuntimeError):
            handler(data).hold(**arguments(data))

        assert connection.in_transaction
    finally:
        connection.rollback()


def test_hold_write_failure_rolls_back(atomic_context):
    data = atomic_context
    connection = data["connection"]

    connection.execute("""
        CREATE TRIGGER main.injected_hold_failure
        BEFORE UPDATE ON main.recovery_events
        BEGIN
            SELECT RAISE(ABORT, 'Injected HOLD failure');
        END
    """)

    import sqlite3

    before = snapshot(data)

    with pytest.raises(sqlite3.DatabaseError):
        handler(data).hold(**arguments(data))

    assert snapshot(data) == before
    assert not connection.in_transaction
    data["lock"].assert_owned()



def test_temporary_trigger_security_boundary(
    atomic_context,
):
    from app.db.recovery_execution_journal_repository import (
        JournalIntegrityError,
    )

    data = atomic_context
    connection = data["connection"]

    connection.execute("""
        CREATE TEMP TRIGGER injected_temp_hold_failure
        BEFORE UPDATE ON main.recovery_events
        BEGIN
            SELECT RAISE(
                ABORT,
                'Temporary trigger must not execute'
            );
        END
    """)

    before = snapshot(data)

    with pytest.raises(
        JournalIntegrityError,
        match="Temporary schema objects are not allowed",
    ):
        handler(data).hold(**arguments(data))

    assert snapshot(data) == before
    assert not connection.in_transaction

    row = connection.execute("""
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
    """, (
        data["request"].event_id,
    )).fetchone()

    assert row[0] == "VALIDATING"

    data["lock"].assert_owned()
