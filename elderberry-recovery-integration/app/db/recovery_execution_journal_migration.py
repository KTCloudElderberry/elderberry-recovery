"""Explicit V1 to V2 journal migration.

Requires a caller-owned transaction.
Does not open or commit a database.
"""

import sqlite3

from app.db.recovery_execution_journal_schema_v1 import (
    SCHEMA_STATEMENTS as V1_STATEMENTS,
)

from app.db.recovery_execution_journal_schema import (
    SCHEMA_STATEMENTS as V2_STATEMENTS,
    REQUIRED_OBJECTS,
    _normalize_sql,
    install_execution_journal_schema,
)


TABLE = "recovery_execution_journal"

TEMP_TABLE = "recovery_execution_journal_v2_migration"

TRIGGERS = (
    "trg_recovery_execution_journal_no_update",
    "trg_recovery_execution_journal_no_delete",
    "trg_recovery_execution_journal_insert_guard",
)


def definitions(statements):
    return {
        statement.split()[5]: statement
        for statement in statements
    }


def migrate_execution_journal_v1_to_v2(connection):
    if type(connection) is not sqlite3.Connection:
        raise TypeError("SQLite connection required")

    if not connection.in_transaction:
        raise RuntimeError("Active transaction required")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone() != (1,):
        raise RuntimeError("Foreign keys required")

    if connection.execute("""
        SELECT name FROM sqlite_temp_master
        WHERE type IN ('table', 'view', 'trigger')
        LIMIT 1
    """).fetchone() is not None:
        raise RuntimeError("Temporary objects prohibited")

    old = definitions(V1_STATEMENTS)
    new = definitions(V2_STATEMENTS)

    actual = {}

    for name, expected_type in REQUIRED_OBJECTS.items():
        row = connection.execute("""
            SELECT type, sql
            FROM main.sqlite_master
            WHERE name = ?
        """, (name,)).fetchone()

        if row is None or row[0] != expected_type:
            raise RuntimeError("Incomplete journal schema")

        actual[name] = _normalize_sql(row[1])

    if actual == {
        name: _normalize_sql(sql)
        for name, sql in new.items()
    }:
        install_execution_journal_schema(connection)
        return "ALREADY_V2"

    if actual != {
        name: _normalize_sql(sql)
        for name, sql in old.items()
    }:
        raise RuntimeError("Unrecognized legacy schema")

    if connection.execute("""
        SELECT name FROM main.sqlite_master
        WHERE name = ?
    """, (TEMP_TABLE,)).fetchone() is not None:
        raise RuntimeError("Migration table already exists")

    # Reject unknown inbound foreign keys before rebuilding.
    tables = connection.execute("""
        SELECT name FROM main.sqlite_master
        WHERE type = 'table'
    """).fetchall()

    for (name,) in tables:
        escaped = name.replace('"', '""')

        for row in connection.execute(
            f'PRAGMA main.foreign_key_list("{escaped}")'
        ):
            if row[2] == TABLE:
                raise RuntimeError(
                    "Inbound journal foreign key requires review"
                )

    objects = connection.execute("""
        SELECT name, type
        FROM main.sqlite_master
        WHERE tbl_name = ?
          AND type IN ('trigger', 'index')
          AND sql IS NOT NULL
    """, (TABLE,)).fetchall()

    if set(objects) != {
        (name, "trigger") for name in TRIGGERS
    }:
        raise RuntimeError("Unexpected journal dependencies")

    if connection.execute(
        "PRAGMA main.foreign_key_check"
    ).fetchall():
        raise RuntimeError("Existing foreign key violations")

    connection.execute("SAVEPOINT journal_v2_migration")

    try:
        columns = (
            "operation_id, revision, status, "
            "recorded_at, entry_json"
        )

        create_sql = new[TABLE].replace(
            "CREATE TABLE IF NOT EXISTS " + TABLE,
            "CREATE TABLE " + TEMP_TABLE,
            1,
        )

        connection.execute(create_sql)

        connection.execute(f"""
            INSERT INTO main.{TEMP_TABLE} ({columns})
            SELECT {columns} FROM main.{TABLE}
        """)

        for left, right in (
            (TABLE, TEMP_TABLE),
            (TEMP_TABLE, TABLE),
        ):
            mismatch = connection.execute(f"""
                SELECT {columns} FROM main.{left}
                EXCEPT
                SELECT {columns} FROM main.{right}
                LIMIT 1
            """).fetchone()

            if mismatch is not None:
                raise RuntimeError("Journal copy mismatch")

        for name in TRIGGERS:
            connection.execute(
                f"DROP TRIGGER main.{name}"
            )

        connection.execute(f"DROP TABLE main.{TABLE}")

        # Recreate using the canonical SQL definition,
        # rather than ALTER TABLE RENAME.
        connection.execute(new[TABLE])

        connection.execute(f"""
            INSERT INTO main.{TABLE} ({columns})
            SELECT {columns} FROM main.{TEMP_TABLE}
        """)

        for left, right in (
            (TABLE, TEMP_TABLE),
            (TEMP_TABLE, TABLE),
        ):
            if connection.execute(f"""
                SELECT {columns} FROM main.{left}
                EXCEPT
                SELECT {columns} FROM main.{right}
                LIMIT 1
            """).fetchone() is not None:
                raise RuntimeError("Journal restoration mismatch")

        connection.execute(
            f"DROP TABLE main.{TEMP_TABLE}"
        )

        for name in TRIGGERS:
            connection.execute(new[name])

        install_execution_journal_schema(connection)

        if connection.execute(
            "PRAGMA main.foreign_key_check"
        ).fetchall():
            raise RuntimeError("Foreign key check failed")

        if connection.execute(
            "PRAGMA main.integrity_check"
        ).fetchone() != ("ok",):
            raise RuntimeError("Integrity check failed")

        connection.execute(
            "RELEASE SAVEPOINT journal_v2_migration"
        )

        return "MIGRATED_V1_TO_V2"

    except BaseException:
        connection.execute(
            "ROLLBACK TO SAVEPOINT journal_v2_migration"
        )

        connection.execute(
            "RELEASE SAVEPOINT journal_v2_migration"
        )

        raise
