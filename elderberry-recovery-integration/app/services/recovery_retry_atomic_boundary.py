import sqlite3
from contextlib import contextmanager


@contextmanager
def retry_atomic_boundary(
    *,
    connection,
    process_lock,
):
    """Own an isolated retry preparation transaction."""

    if type(connection) is not sqlite3.Connection:
        raise TypeError("SQLite connection required")

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    process_lock.assert_owned()

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PermissionError("Foreign keys required")

    if any(
        row[1] not in ("main", "temp")
        for row in connection.execute(
            "PRAGMA database_list"
        )
    ):
        raise PermissionError("Attached database prohibited")

    if connection.execute(
        "SELECT name FROM sqlite_temp_master LIMIT 1"
    ).fetchone() is not None:
        raise PermissionError("Temporary schema prohibited")

    connection.execute("BEGIN IMMEDIATE")

    try:
        process_lock.assert_owned()

        yield connection

        if not connection.in_transaction:
            raise RuntimeError(
                "Transaction ownership lost"
            )

        process_lock.assert_owned()

        if connection.execute(
            "PRAGMA foreign_key_check"
        ).fetchone() is not None:
            raise PermissionError(
                "Foreign key violation"
            )

        connection.commit()

    except BaseException:
        if connection.in_transaction:
            connection.rollback()
        raise
