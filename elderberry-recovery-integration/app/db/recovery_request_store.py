"""Durable recovery request storage within the journal transaction."""

import sqlite3


class RecoveryRequestStoreError(RuntimeError):
    pass


def _require_transaction(connection):
    if not isinstance(connection, sqlite3.Connection):
        raise RecoveryRequestStoreError(
            "SQLite connection required"
        )

    if not connection.in_transaction:
        raise RecoveryRequestStoreError(
            "Journal transaction required"
        )

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise RecoveryRequestStoreError(
            "Foreign keys required"
        )


def install_request_store(connection):
    _require_transaction(connection)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS
        main.recovery_execution_requests (
            operation_id TEXT PRIMARY KEY NOT NULL,
            request_json TEXT NOT NULL
                CHECK(length(request_json) > 0),
            FOREIGN KEY(operation_id)
                REFERENCES recovery_execution_operations(
                    operation_id
                )
                ON DELETE RESTRICT
        )
    """)


def insert_request(
    connection,
    *,
    operation_id,
    request_json,
):
    _require_transaction(connection)

    if (
        type(operation_id) is not str
        or not operation_id
        or type(request_json) is not str
        or not request_json
    ):
        raise RecoveryRequestStoreError(
            "Invalid request storage context"
        )

    install_request_store(connection)

    connection.execute("""
        INSERT INTO main.recovery_execution_requests (
            operation_id,
            request_json
        )
        VALUES (?, ?)
    """, (operation_id, request_json))

    if load_request_json(
        connection,
        operation_id=operation_id,
    ) != request_json:
        raise RecoveryRequestStoreError(
            "Request persistence readback mismatch"
        )


def load_request_json(
    connection,
    *,
    operation_id,
):
    _require_transaction(connection)

    exists = connection.execute("""
        SELECT 1
        FROM main.sqlite_master
        WHERE type = 'table'
          AND name = 'recovery_execution_requests'
    """).fetchone()

    if exists is None:
        raise RecoveryRequestStoreError(
            "Durable request unavailable"
        )

    row = connection.execute("""
        SELECT request_json
        FROM main.recovery_execution_requests
        WHERE operation_id = ?
    """, (operation_id,)).fetchone()

    if row is None or type(row[0]) is not str:
        raise RecoveryRequestStoreError(
            "Durable request unavailable"
        )

    return row[0]
