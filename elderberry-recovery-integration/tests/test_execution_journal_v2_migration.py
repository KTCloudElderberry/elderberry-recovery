import sqlite3

import pytest

from app.db.recovery_execution_journal_schema_v1 import (
    SCHEMA_STATEMENTS,
)

from app.db.recovery_execution_journal_migration import (
    migrate_execution_journal_v1_to_v2,
)


@pytest.fixture
def connection():
    db = sqlite3.connect(":memory:")
    db.execute("PRAGMA foreign_keys=ON")

    db.executescript("""
        CREATE TABLE recovery_events (
            event_id TEXT PRIMARY KEY,
            incident_id TEXT,
            incident_status TEXT,
            failure_type TEXT,
            status TEXT
        );

        CREATE TABLE recovery_execution_locks (
            lock_name TEXT PRIMARY KEY,
            event_id TEXT,
            acquired_at TEXT
        );
    """)

    for statement in SCHEMA_STATEMENTS:
        db.execute(statement)

    timestamp = "2026-11-30T00:00:00+00:00"

    db.execute("""
        INSERT INTO recovery_events
        VALUES ('event-test', 'incident-test',
                'OPEN', 'SITE_OUTAGE', 'HOLD')
    """)

    db.execute("""
        INSERT INTO recovery_execution_locks
        VALUES ('GLOBAL_RECOVERY', 'event-test', ?)
    """, (timestamp,))

    db.execute("""
        INSERT INTO recovery_execution_operations
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        "operation-test",
        "event-test",
        "incident-test",
        "attempt-test",
        "PRIMARY_FENCING",
        "a" * 64,
        timestamp,
        timestamp,
        "{}",
    ))

    db.execute("""
        INSERT INTO recovery_execution_journal
        VALUES (?, ?, ?, ?, ?)
    """, (
        "operation-test",
        0,
        "INTENT_RECORDED",
        timestamp,
        "{}",
    ))

    db.commit()

    yield db

    db.close()


def dump(db):
    return tuple(db.iterdump())


def test_migration_preserves_data(connection):
    before = connection.execute("""
        SELECT * FROM recovery_execution_journal
    """).fetchall()

    connection.execute("BEGIN IMMEDIATE")

    assert migrate_execution_journal_v1_to_v2(
        connection
    ) == "MIGRATED_V1_TO_V2"

    assert connection.in_transaction

    assert connection.execute("""
        SELECT * FROM recovery_execution_journal
    """).fetchall() == before

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    connection.commit()


def test_migration_idempotent(connection):
    connection.execute("BEGIN IMMEDIATE")

    migrate_execution_journal_v1_to_v2(connection)

    before = dump(connection)

    assert migrate_execution_journal_v1_to_v2(
        connection
    ) == "ALREADY_V2"

    assert dump(connection) == before


def test_caller_rollback(connection):
    before = dump(connection)

    connection.execute("BEGIN IMMEDIATE")

    migrate_execution_journal_v1_to_v2(connection)

    connection.rollback()

    assert dump(connection) == before


def test_transaction_required(connection):
    with pytest.raises(RuntimeError):
        migrate_execution_journal_v1_to_v2(connection)


def test_unknown_schema_rejected(connection):
    connection.execute("""
        DROP TRIGGER trg_recovery_execution_journal_no_update
    """)

    connection.commit()
    before = dump(connection)

    connection.execute("BEGIN IMMEDIATE")

    with pytest.raises(RuntimeError):
        migrate_execution_journal_v1_to_v2(connection)

    assert dump(connection) == before


def test_append_only_preserved(connection):
    connection.execute("BEGIN IMMEDIATE")

    migrate_execution_journal_v1_to_v2(connection)

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute("""
            DELETE FROM recovery_execution_journal
        """)

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute("""
            UPDATE recovery_execution_journal
            SET status='VERIFIED'
        """)


def test_new_status_supported(connection):
    connection.execute("BEGIN IMMEDIATE")

    migrate_execution_journal_v1_to_v2(connection)

    connection.execute("""
        INSERT INTO recovery_execution_journal
        VALUES (
            'operation-test',
            1,
            'MANUAL_ATTESTED',
            '2026-11-30T00:00:01+00:00',
            '{}'
        )
    """)

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute("""
            INSERT INTO recovery_execution_journal
            VALUES (
                'operation-test',
                2,
                'VERIFIED',
                '2026-11-30T00:00:02+00:00',
                '{}'
            )
        """)


def test_inbound_foreign_key_rejected(connection):
    connection.execute("""
        CREATE TABLE journal_dependency (
            operation_id TEXT,
            revision INTEGER,
            FOREIGN KEY(operation_id, revision)
                REFERENCES recovery_execution_journal(
                    operation_id, revision
                )
        )
    """)

    connection.commit()
    before = dump(connection)

    connection.execute("BEGIN IMMEDIATE")

    with pytest.raises(RuntimeError):
        migrate_execution_journal_v1_to_v2(connection)

    assert dump(connection) == before
