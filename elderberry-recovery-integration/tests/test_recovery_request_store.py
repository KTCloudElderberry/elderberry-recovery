import sqlite3

import pytest

from app.db.recovery_request_store import (
    RecoveryRequestStoreError,
    insert_request,
    load_request_json,
    install_request_store,
)


@pytest.fixture
def connection(tmp_path):
    db = tmp_path / "request-store.sqlite3"

    conn = sqlite3.connect(db)
    conn.execute("PRAGMA foreign_keys = ON")

    conn.execute("""
        CREATE TABLE recovery_execution_operations (
            operation_id TEXT PRIMARY KEY
        )
    """)

    conn.commit()

    try:
        yield conn
    finally:
        conn.close()


def create_operation(connection):
    connection.execute("""
        INSERT INTO recovery_execution_operations
        VALUES ('operation-1')
    """)


def test_request_commit_and_reopen(connection):
    connection.execute("BEGIN IMMEDIATE")
    create_operation(connection)

    insert_request(
        connection,
        operation_id="operation-1",
        request_json='{"value":"original"}',
    )

    connection.commit()

    database = connection.execute(
        "PRAGMA database_list"
    ).fetchone()[2]

    reopened = sqlite3.connect(database)

    try:
        reopened.execute("PRAGMA foreign_keys = ON")
        reopened.execute("BEGIN")

        assert load_request_json(
            reopened,
            operation_id="operation-1",
        ) == '{"value":"original"}'

        reopened.rollback()
    finally:
        reopened.close()


def test_operation_and_request_rollback(connection):
    connection.execute("BEGIN IMMEDIATE")
    create_operation(connection)

    insert_request(
        connection,
        operation_id="operation-1",
        request_json="{}",
    )

    connection.rollback()

    assert connection.execute("""
        SELECT COUNT(*)
        FROM recovery_execution_operations
    """).fetchone()[0] == 0

    connection.execute("BEGIN")

    with pytest.raises(
        RecoveryRequestStoreError,
        match="Durable request unavailable",
    ):
        load_request_json(
            connection,
            operation_id="operation-1",
        )

    connection.rollback()


def test_duplicate_request_cannot_overwrite(connection):
    connection.execute("BEGIN IMMEDIATE")
    create_operation(connection)

    insert_request(
        connection,
        operation_id="operation-1",
        request_json='{"value":"original"}',
    )

    with pytest.raises(sqlite3.IntegrityError):
        insert_request(
            connection,
            operation_id="operation-1",
            request_json='{"value":"replacement"}',
        )

    assert load_request_json(
        connection,
        operation_id="operation-1",
    ) == '{"value":"original"}'

    connection.rollback()


def test_orphan_request_blocked(connection):
    connection.execute("BEGIN IMMEDIATE")

    with pytest.raises(sqlite3.IntegrityError):
        insert_request(
            connection,
            operation_id="missing-operation",
            request_json="{}",
        )

    connection.rollback()


def test_historical_operation_without_request(connection):
    connection.execute("BEGIN IMMEDIATE")
    create_operation(connection)
    install_request_store(connection)
    connection.commit()

    connection.execute("BEGIN")

    with pytest.raises(
        RecoveryRequestStoreError,
        match="Durable request unavailable",
    ):
        load_request_json(
            connection,
            operation_id="operation-1",
        )

    connection.rollback()


def test_transaction_required(connection):
    with pytest.raises(
        RecoveryRequestStoreError,
        match="Journal transaction required",
    ):
        install_request_store(connection)


def test_foreign_keys_required(connection):
    connection.execute("PRAGMA foreign_keys = OFF")
    connection.execute("BEGIN IMMEDIATE")

    with pytest.raises(
        RecoveryRequestStoreError,
        match="Foreign keys required",
    ):
        install_request_store(connection)

    connection.rollback()


def test_parent_operation_delete_blocked(connection):
    connection.execute("BEGIN IMMEDIATE")
    create_operation(connection)

    insert_request(
        connection,
        operation_id="operation-1",
        request_json="{}",
    )

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute("""
            DELETE FROM recovery_execution_operations
            WHERE operation_id = 'operation-1'
        """)

    connection.rollback()
