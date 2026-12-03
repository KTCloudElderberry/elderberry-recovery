"""Explicit external service probe journal schema.

Installation requires an existing execution journal
and a caller-owned SQLite transaction.

Importing this module does not open a database.
Stored probe metadata does not authorize recovery.
"""

import sqlite3

from app.db.recovery_execution_journal_schema import (
    REQUIRED_OBJECTS as BASE_REQUIRED_OBJECTS,
    _expected_object_sql as base_expected_object_sql,
    _normalize_sql,
)


PROBE_SCHEMA_VERSION = 1


SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS recovery_external_service_probes (
        operation_id TEXT NOT NULL
            CHECK (
                length(operation_id) BETWEEN 1 AND 128
            ),

        sequence INTEGER NOT NULL
            CHECK (
                typeof(sequence) = 'integer'
                AND sequence BETWEEN 1 AND 64
            ),

        probe_id TEXT NOT NULL
            CHECK (
                length(probe_id) BETWEEN 1 AND 128
            ),

        provider TEXT NOT NULL
            CHECK (
                length(provider) BETWEEN 1 AND 128
                AND substr(provider, 1, 9) <> 'internal:'
            ),

        evidence_reference TEXT
            CHECK (
                evidence_reference IS NULL
                OR length(evidence_reference)
                    BETWEEN 1 AND 512
            ),

        started_at TEXT NOT NULL
            CHECK (
                length(started_at) BETWEEN 1 AND 64
            ),

        checked_at TEXT NOT NULL
            CHECK (
                length(checked_at) BETWEEN 1 AND 64
            ),

        recorded_at TEXT NOT NULL
            CHECK (
                length(recorded_at) BETWEEN 1 AND 64
            ),

        hash_version INTEGER NOT NULL
            CHECK (
                typeof(hash_version) = 'integer'
                AND hash_version = 1
            ),

        entry_sha256 TEXT NOT NULL
            CHECK (
                length(entry_sha256) = 64
                AND entry_sha256 NOT GLOB '*[^0-9a-f]*'
            ),

        previous_entry_sha256 TEXT
            CHECK (
                previous_entry_sha256 IS NULL
                OR (
                    length(previous_entry_sha256) = 64
                    AND previous_entry_sha256
                        NOT GLOB '*[^0-9a-f]*'
                )
            ),

        entry_json TEXT NOT NULL
            CHECK (
                typeof(entry_json) = 'text'
                AND length(CAST(entry_json AS BLOB))
                    BETWEEN 1 AND 8192
            ),

        CHECK (
            (
                sequence = 1
                AND previous_entry_sha256 IS NULL
            )
            OR
            (
                sequence > 1
                AND previous_entry_sha256 IS NOT NULL
            )
        ),

        PRIMARY KEY (
            operation_id,
            sequence
        ),

        UNIQUE (
            operation_id,
            probe_id
        ),

        UNIQUE (
            operation_id,
            evidence_reference
        ),

        UNIQUE (
            operation_id,
            entry_sha256
        ),

        FOREIGN KEY (operation_id)
            REFERENCES recovery_execution_operations(
                operation_id
            )
            ON DELETE RESTRICT
            ON UPDATE RESTRICT
    )
    """,

    """
    CREATE TRIGGER IF NOT EXISTS
        trg_external_service_probe_no_update
    BEFORE UPDATE ON recovery_external_service_probes
    BEGIN
        SELECT RAISE(
            ABORT,
            'External service probe journal is append-only'
        );
    END
    """,

    """
    CREATE TRIGGER IF NOT EXISTS
        trg_external_service_probe_no_delete
    BEFORE DELETE ON recovery_external_service_probes
    BEGIN
        SELECT RAISE(
            ABORT,
            'External service probe cannot be deleted'
        );
    END
    """,

    """
    CREATE TRIGGER IF NOT EXISTS
        trg_external_service_probe_insert_guard
    BEFORE INSERT ON recovery_external_service_probes
    BEGIN
        SELECT CASE
            WHEN EXISTS (
                SELECT 1
                FROM recovery_external_service_probes AS p
                WHERE p.operation_id = NEW.operation_id
                  AND (
                       p.sequence = NEW.sequence
                       OR p.probe_id = NEW.probe_id
                       OR p.entry_sha256 = NEW.entry_sha256
                       OR (
                           NEW.evidence_reference IS NOT NULL
                           AND p.evidence_reference =
                               NEW.evidence_reference
                       )
                  )
            )
            THEN RAISE(
                ABORT,
                'Duplicate external service probe'
            )
        END;

        SELECT CASE
            WHEN NOT EXISTS (
                SELECT 1
                FROM recovery_execution_operations AS o
                JOIN recovery_events AS e
                  ON e.event_id = o.event_id
                JOIN recovery_execution_locks AS l
                  ON l.event_id = o.event_id
                JOIN recovery_execution_journal AS j
                  ON j.operation_id = o.operation_id
                WHERE o.operation_id = NEW.operation_id
                  AND o.stage = 'EXTERNAL_SERVICE'
                  AND e.incident_id = o.incident_id
                  AND e.incident_status = 'OPEN'
                  AND e.failure_type = 'SITE_OUTAGE'
                  AND e.status = 'VERIFYING'
                  AND l.lock_name = 'GLOBAL_RECOVERY'
                  AND l.acquired_at = o.lock_acquired_at
                  AND j.revision = 1
                  AND j.status = 'DISPATCHING'
                  AND NOT EXISTS (
                      SELECT 1
                      FROM recovery_execution_journal AS n
                      WHERE n.operation_id = o.operation_id
                        AND n.revision > j.revision
                  )
            )
            THEN RAISE(
                ABORT,
                'External service probe context mismatch'
            )
        END;

        SELECT CASE
            WHEN NEW.sequence <> COALESCE(
                (
                    SELECT MAX(sequence) + 1
                    FROM recovery_external_service_probes
                    WHERE operation_id = NEW.operation_id
                ),
                1
            )
            THEN RAISE(
                ABORT,
                'Invalid external service probe sequence'
            )
        END;

        SELECT CASE
            WHEN NEW.sequence > 1
             AND NOT EXISTS (
                 SELECT 1
                 FROM recovery_external_service_probes AS p
                 WHERE p.operation_id = NEW.operation_id
                   AND p.sequence = NEW.sequence - 1
                   AND p.entry_sha256 =
                       NEW.previous_entry_sha256
                   AND p.provider = NEW.provider
             )
            THEN RAISE(
                ABORT,
                'External service probe predecessor mismatch'
            )
        END;
    END
    """,
)


REQUIRED_OBJECTS = {
    "recovery_external_service_probes": "table",
    "trg_external_service_probe_no_update": "trigger",
    "trg_external_service_probe_no_delete": "trigger",
    "trg_external_service_probe_insert_guard": "trigger",
}


def _expected_object_sql() -> dict:
    result = {}

    for statement in SCHEMA_STATEMENTS:
        words = statement.split()

        if words[:2] not in (
            ["CREATE", "TABLE"],
            ["CREATE", "TRIGGER"],
        ):
            raise RuntimeError(
                "Unexpected probe schema statement"
            )

        if words[2:5] != [
            "IF", "NOT", "EXISTS"
        ]:
            raise RuntimeError(
                "Unexpected probe schema declaration"
            )

        name = words[5]

        if name in result:
            raise RuntimeError(
                "Duplicate probe schema declaration"
            )

        result[name] = _normalize_sql(statement)

    if set(result) != set(REQUIRED_OBJECTS):
        raise RuntimeError(
            "Incomplete probe schema definition"
        )

    return result


def _verify_base_schema(
    connection: sqlite3.Connection,
) -> None:
    expected_sql = base_expected_object_sql()

    for name, expected_type in (
        BASE_REQUIRED_OBJECTS.items()
    ):
        row = connection.execute(
            """
            SELECT type, sql
            FROM main.sqlite_master
            WHERE name = ?
            """,
            (name,),
        ).fetchone()

        if (
            row is None
            or row[0] != expected_type
            or not isinstance(row[1], str)
            or _normalize_sql(row[1])
                != expected_sql[name]
        ):
            raise RuntimeError(
                "Base execution journal schema mismatch"
            )


def _existing_probe_objects(
    connection: sqlite3.Connection,
) -> set:
    expected_sql = _expected_object_sql()
    existing = set()

    for name, expected_type in (
        REQUIRED_OBJECTS.items()
    ):
        row = connection.execute(
            """
            SELECT type, sql
            FROM main.sqlite_master
            WHERE name = ?
            """,
            (name,),
        ).fetchone()

        if row is None:
            continue

        if (
            row[0] != expected_type
            or not isinstance(row[1], str)
            or _normalize_sql(row[1])
                != expected_sql[name]
        ):
            raise RuntimeError(
                "Existing probe journal schema conflicts"
            )

        existing.add(name)

    return existing


def install_external_service_probe_journal_schema(
    connection: sqlite3.Connection,
) -> None:
    """Install the extension in a caller-owned transaction.

    Does not open, commit, roll back or close a connection.
    Existing base journal objects are not modified.
    """

    if not isinstance(
        connection,
        sqlite3.Connection,
    ):
        raise TypeError(
            "SQLite connection is required"
        )

    if not connection.in_transaction:
        raise RuntimeError(
            "Caller-owned transaction is required"
        )

    foreign_keys = connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()

    if foreign_keys is None or foreign_keys[0] != 1:
        raise RuntimeError(
            "Foreign key enforcement is required"
        )

    temporary_objects = connection.execute(
        """
        SELECT name
        FROM temp.sqlite_master
        WHERE type IN ('table', 'view', 'trigger')
        LIMIT 1
        """
    ).fetchone()

    if temporary_objects is not None:
        raise RuntimeError(
            "Temporary schema objects are not allowed"
        )

    _verify_base_schema(connection)

    existing = _existing_probe_objects(connection)

    if existing and existing != set(REQUIRED_OBJECTS):
        raise RuntimeError(
            "Partial probe journal schema detected"
        )

    if not existing:
        for statement in SCHEMA_STATEMENTS:
            connection.execute(statement)

    if _existing_probe_objects(connection) != set(
        REQUIRED_OBJECTS
    ):
        raise RuntimeError(
            "Probe journal schema verification failed"
        )

    _verify_base_schema(connection)

    if not connection.in_transaction:
        raise RuntimeError(
            "Schema transaction was unexpectedly closed"
        )
