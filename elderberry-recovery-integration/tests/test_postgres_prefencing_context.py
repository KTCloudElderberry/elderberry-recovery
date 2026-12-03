from datetime import datetime, timedelta, timezone
from dataclasses import FrozenInstanceError

import pytest

from test_postgres_lineage_repository import context

from app.services.postgres_prefencing_context import (
    PreFencingContext,
    PreFencingContextError,
    PreFencingContextValidator,
)


@pytest.fixture
def durable_context(context):
    _, connection, lock, _ = context

    # Minimal isolated schema for boundary validation.
    # Actual application schema integration follows.
    connection.executescript("""
        CREATE TABLE recovery_events (
            event_id TEXT PRIMARY KEY,
            incident_id TEXT NOT NULL,
            incident_status TEXT NOT NULL,
            failure_type TEXT NOT NULL,
            status TEXT NOT NULL
        );

        CREATE TABLE recovery_execution_locks (
            lock_name TEXT PRIMARY KEY,
            event_id TEXT NOT NULL,
            acquired_at TEXT NOT NULL,
            FOREIGN KEY(event_id)
                REFERENCES recovery_events(event_id)
        );

        CREATE TABLE recovery_execution_operations (
            operation_id TEXT PRIMARY KEY,
            event_id TEXT NOT NULL
        );

        CREATE TABLE diagnosis_event_history (
            recovery_event_id TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            status TEXT NOT NULL
        );
    """)

    acquired = datetime.now(timezone.utc)

    connection.execute(
        """
        INSERT INTO recovery_events
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            "event-test",
            "incident-test",
            "OPEN",
            "SITE_OUTAGE",
            "VALIDATING",
        ),
    )

    connection.execute(
        """
        INSERT INTO recovery_execution_locks
        VALUES (?, ?, ?)
        """,
        (
            "GLOBAL_RECOVERY",
            "event-test",
            acquired.isoformat(),
        ),
    )

    connection.commit()

    validator = PreFencingContextValidator(
        connection=connection,
        process_lock=lock,
    )

    return {
        "connection": connection,
        "lock": lock,
        "validator": validator,
        "arguments": {
            "event_id": "event-test",
            "incident_id": "incident-test",
            "lock_acquired_at": acquired,
        },
    }


def validate(data, **changes):
    arguments = dict(data["arguments"])
    arguments.update(changes)

    return data["validator"].validate(
        **arguments
    )


def snapshot(data):
    return tuple(
        data["connection"].iterdump()
    )


def execute(data, sql, parameters=()):
    connection = data["connection"]
    connection.execute(sql, parameters)
    connection.commit()


def test_valid_durable_context(durable_context):
    data = durable_context
    before = snapshot(data)

    result = validate(data)

    assert type(result) is PreFencingContext

    assert result.event_id == "event-test"
    assert result.incident_id == "incident-test"

    assert result.lock_acquired_at == (
        data["arguments"]["lock_acquired_at"]
    )

    assert snapshot(data) == before
    assert not data["connection"].in_transaction

    data["lock"].assert_owned()


def test_immutable_context(durable_context):
    result = validate(durable_context)

    with pytest.raises(FrozenInstanceError):
        result.event_id = "other"


def test_missing_global_lock(durable_context):
    data = durable_context

    execute(
        data,
        "DELETE FROM recovery_execution_locks",
    )

    with pytest.raises(
        PreFencingContextError,
        match="GLOBAL_RECOVERY_LOCK_UNAVAILABLE",
    ):
        validate(data)


def test_wrong_lock_name(durable_context):
    data = durable_context

    execute(
        data,
        """
        UPDATE recovery_execution_locks
        SET lock_name = 'OTHER_LOCK'
        """,
    )

    with pytest.raises(
        PreFencingContextError,
        match="GLOBAL_RECOVERY_LOCK_UNAVAILABLE",
    ):
        validate(data)


def test_wrong_event(durable_context):
    with pytest.raises(
        PreFencingContextError,
        match="GLOBAL_RECOVERY_LOCK_UNAVAILABLE",
    ):
        validate(
            durable_context,
            event_id="different-event",
        )


def test_wrong_incident(durable_context):
    with pytest.raises(
        PreFencingContextError,
        match="RECOVERY_EVENT_CONTEXT_MISMATCH",
    ):
        validate(
            durable_context,
            incident_id="different-incident",
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("incident_status", "CLOSED"),
        ("failure_type", "RECOVERY_UNAVAILABLE"),
        ("status", "RECOVERING"),
        ("status", "COMPLETED"),
        ("status", "HOLD"),
        ("status", "FAILED"),
    ],
)
def test_invalid_event_state(
    durable_context, field, value,
):
    data = durable_context

    execute(
        data,
        f"UPDATE recovery_events SET {field} = ?",
        (value,),
    )

    before = snapshot(data)

    with pytest.raises(
        PreFencingContextError,
        match="RECOVERY_EVENT_CONTEXT_MISMATCH",
    ):
        validate(data)

    assert snapshot(data) == before


def test_lock_generation_mismatch(
    durable_context,
):
    data = durable_context

    acquired = (
        data["arguments"]["lock_acquired_at"]
        - timedelta(seconds=1)
    )

    with pytest.raises(
        PreFencingContextError,
        match="RECOVERY_LOCK_GENERATION_MISMATCH",
    ):
        validate(
            data,
            lock_acquired_at=acquired,
        )


@pytest.mark.parametrize("value", [
    None,
    "invalid",
    datetime.now(),
    datetime.now(timezone.utc)
        + timedelta(days=1),
])
def test_invalid_lock_timestamp(
    durable_context, value,
):
    with pytest.raises(
        PreFencingContextError,
        match="INVALID_RECOVERY_LOCK_TIMESTAMP",
    ):
        validate(
            durable_context,
            lock_acquired_at=value,
        )


def test_invalid_durable_timestamp(
    durable_context,
):
    data = durable_context

    execute(
        data,
        """
        UPDATE recovery_execution_locks
        SET acquired_at = 'invalid'
        """,
    )

    with pytest.raises(
        PreFencingContextError,
        match="INVALID_DURABLE_LOCK_TIMESTAMP",
    ):
        validate(data)


def test_resolved_diagnosis(durable_context):
    data = durable_context

    execute(
        data,
        """
        INSERT INTO diagnosis_event_history
        VALUES (?, ?, ?)
        """,
        (
            "event-test",
            "incident-test",
            "resolved",
        ),
    )

    with pytest.raises(
        PreFencingContextError,
        match="DIAGNOSIS_ALREADY_RESOLVED",
    ):
        validate(data)


def test_existing_execution(durable_context):
    data = durable_context

    execute(
        data,
        """
        INSERT INTO recovery_execution_operations
        VALUES (?, ?)
        """,
        ("existing-operation", "event-test"),
    )

    before = snapshot(data)

    with pytest.raises(
        PreFencingContextError,
        match=(
            "EXISTING_EXECUTION_REQUIRES_RECONCILIATION"
        ),
    ):
        validate(data)

    assert snapshot(data) == before


@pytest.mark.parametrize("value", [
    None, "", " ", "invalid id", 123,
])
def test_invalid_identity(
    durable_context, value,
):
    with pytest.raises(
        PreFencingContextError,
        match="INVALID_RECOVERY_CONTEXT_IDENTITY",
    ):
        validate(
            durable_context,
            event_id=value,
        )


def test_active_transaction(durable_context):
    data = durable_context
    connection = data["connection"]

    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match=r"^Idle connection required$",
        ):
            validate(data)

        assert connection.in_transaction

    finally:
        connection.rollback()


def test_foreign_keys_disabled(durable_context):
    data = durable_context

    data["connection"].execute(
        "PRAGMA foreign_keys=OFF"
    )

    with pytest.raises(PermissionError):
        validate(data)


@pytest.mark.parametrize("table", [
    "recovery_events",
    "recovery_execution_locks",
    "recovery_execution_operations",
    "diagnosis_event_history",
])
def test_temp_schema_shadow(
    durable_context, table,
):
    data = durable_context

    data["connection"].execute(
        f"CREATE TEMP TABLE {table} (id TEXT)"
    )

    with pytest.raises(
        PreFencingContextError,
        match="TEMP_RECOVERY_SCHEMA_SHADOW",
    ):
        validate(data)


def test_no_recovery_authority(durable_context):
    result = validate(durable_context)

    for field in (
        "fencing_authorized",
        "promotion_authorized",
        "write_authorized",
        "lock_release_authorized",
    ):
        assert not hasattr(result, field)
