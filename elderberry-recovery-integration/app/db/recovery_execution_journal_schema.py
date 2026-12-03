"""Explicit recovery execution journal schema.

Importing this module does not open a database.
Schema installation requires a caller-owned connection
and an active transaction.

Journal persistence is not execution authorization.
"""

import sqlite3


SCHEMA_VERSION = 2


SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS recovery_execution_operations (
        operation_id TEXT NOT NULL PRIMARY KEY
            CHECK (
                length(operation_id) BETWEEN 1 AND 128
            ),

        event_id TEXT NOT NULL
            CHECK (
                length(event_id) BETWEEN 1 AND 128
            ),

        incident_id TEXT NOT NULL
            CHECK (
                length(incident_id) BETWEEN 1 AND 128
            ),

        attempt_id TEXT NOT NULL
            CHECK (
                length(attempt_id) BETWEEN 1 AND 128
            ),

        stage TEXT NOT NULL
            CHECK (
                stage IN (
                    'PRIMARY_FENCING',
                    'CNPG_PROMOTION',
                    'POSTGRES_WRITE',
                    'CLOUDFLARE_DNS',
                    'EXTERNAL_SERVICE'
                )
            ),

        request_sha256 TEXT NOT NULL
            CHECK (
                length(request_sha256) = 64
                AND request_sha256 NOT GLOB '*[^0-9a-f]*'
            ),

        lock_acquired_at TEXT NOT NULL
            CHECK (
                length(lock_acquired_at) BETWEEN 1 AND 64
            ),

        requested_at TEXT NOT NULL
            CHECK (
                length(requested_at) BETWEEN 1 AND 64
            ),

        operation_json TEXT NOT NULL
            CHECK (
                length(
                    CAST(operation_json AS BLOB)
                ) BETWEEN 1 AND 16384
            ),

        CHECK (operation_id <> attempt_id),
        CHECK (operation_id <> event_id),
        CHECK (operation_id <> incident_id),
        CHECK (attempt_id <> event_id),
        CHECK (attempt_id <> incident_id),

        UNIQUE (attempt_id, stage),

        UNIQUE (
            event_id,
            lock_acquired_at,
            stage
        ),

        FOREIGN KEY (event_id)
            REFERENCES recovery_events(event_id)
            ON DELETE RESTRICT
            ON UPDATE RESTRICT
    )
    """,

    """
    CREATE TABLE IF NOT EXISTS recovery_execution_journal (
        operation_id TEXT NOT NULL,

        revision INTEGER NOT NULL
            CHECK (
                typeof(revision) = 'integer'
                AND revision BETWEEN 0 AND 2147483647
            ),

        status TEXT NOT NULL
            CHECK (
                status IN (
                    'INTENT_RECORDED',
                    'DISPATCHING',
                    'RESULT_RECORDED',
                    'VERIFIED',
                    'MANUAL_ATTESTED',
                    'RECONCILE_REQUIRED',
                    'HOLD'
                )
            ),

        recorded_at TEXT NOT NULL
            CHECK (
                length(recorded_at) BETWEEN 1 AND 64
            ),

        entry_json TEXT NOT NULL
            CHECK (
                length(
                    CAST(entry_json AS BLOB)
                ) BETWEEN 1 AND 32768
            ),

        CHECK (
            (
                revision = 0
                AND status = 'INTENT_RECORDED'
            )
            OR
            (
                revision > 0
                AND status <> 'INTENT_RECORDED'
            )
        ),

        CHECK (
            status <> 'MANUAL_ATTESTED'
            OR revision = 1
        ),

        PRIMARY KEY (
            operation_id,
            revision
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
    CREATE INDEX IF NOT EXISTS
        idx_recovery_execution_operations_event
    ON recovery_execution_operations(
        event_id,
        attempt_id
    )
    """,

    """
    CREATE INDEX IF NOT EXISTS
        idx_recovery_execution_operations_incident
    ON recovery_execution_operations(
        incident_id,
        attempt_id
    )
    """,

    """
    CREATE TRIGGER IF NOT EXISTS
        trg_recovery_execution_operation_no_update
    BEFORE UPDATE ON recovery_execution_operations
    BEGIN
        SELECT RAISE(
            ABORT,
            'Execution operation is immutable'
        );
    END
    """,

    """
    CREATE TRIGGER IF NOT EXISTS
        trg_recovery_execution_operation_no_delete
    BEFORE DELETE ON recovery_execution_operations
    BEGIN
        SELECT RAISE(
            ABORT,
            'Execution operation cannot be deleted'
        );
    END
    """,

    """
    CREATE TRIGGER IF NOT EXISTS
        trg_recovery_execution_journal_no_update
    BEFORE UPDATE ON recovery_execution_journal
    BEGIN
        SELECT RAISE(
            ABORT,
            'Execution journal is append-only'
        );
    END
    """,

    """
    CREATE TRIGGER IF NOT EXISTS
        trg_recovery_execution_journal_no_delete
    BEFORE DELETE ON recovery_execution_journal
    BEGIN
        SELECT RAISE(
            ABORT,
            'Execution journal cannot be deleted'
        );
    END
    """,

    """
    CREATE TRIGGER IF NOT EXISTS
        trg_recovery_execution_operation_insert_guard
    BEFORE INSERT ON recovery_execution_operations
    BEGIN
        SELECT CASE
            WHEN EXISTS (
                SELECT 1
                FROM recovery_execution_operations
                WHERE operation_id = NEW.operation_id
                   OR (
                       attempt_id = NEW.attempt_id
                       AND stage = NEW.stage
                   )
                   OR (
                       event_id = NEW.event_id
                       AND lock_acquired_at =
                           NEW.lock_acquired_at
                       AND stage = NEW.stage
                   )
            )
            THEN RAISE(
                ABORT,
                'Execution operation already exists'
            )
        END;

        SELECT CASE
            WHEN EXISTS (
                SELECT 1
                FROM recovery_execution_operations
                WHERE attempt_id = NEW.attempt_id
                  AND (
                      event_id <> NEW.event_id
                      OR incident_id <> NEW.incident_id
                      OR lock_acquired_at <>
                          NEW.lock_acquired_at
                  )
            )
            THEN RAISE(
                ABORT,
                'Execution attempt identity mismatch'
            )
        END;

        SELECT CASE
            WHEN EXISTS (
                SELECT 1
                FROM recovery_execution_operations
                WHERE event_id = NEW.event_id
                  AND lock_acquired_at =
                      NEW.lock_acquired_at
                  AND attempt_id <> NEW.attempt_id
            )
            THEN RAISE(
                ABORT,
                'Lock generation already has an attempt'
            )
        END;

        SELECT CASE
            WHEN NOT EXISTS (
                SELECT 1
                FROM recovery_events AS e
                JOIN recovery_execution_locks AS l
                  ON l.event_id = e.event_id
                WHERE e.event_id = NEW.event_id
                  AND e.incident_id = NEW.incident_id
                  AND e.incident_status = 'OPEN'
                  AND e.failure_type = 'SITE_OUTAGE'
                  AND l.lock_name = 'GLOBAL_RECOVERY'
                  AND l.acquired_at =
                      NEW.lock_acquired_at
            )
            THEN RAISE(
                ABORT,
                'Execution lock ownership mismatch'
            )
        END;
    END
    """,

    """
    CREATE TRIGGER IF NOT EXISTS
        trg_recovery_execution_journal_insert_guard
    BEFORE INSERT ON recovery_execution_journal
    BEGIN
        SELECT CASE
            WHEN NOT EXISTS (
                SELECT 1
                FROM recovery_execution_operations AS o
                JOIN recovery_events AS e
                  ON e.event_id = o.event_id
                JOIN recovery_execution_locks AS l
                  ON l.event_id = o.event_id
                WHERE o.operation_id =
                      NEW.operation_id
                  AND e.incident_id = o.incident_id
                  AND e.incident_status = 'OPEN'
                  AND e.failure_type = 'SITE_OUTAGE'
                  AND l.lock_name = 'GLOBAL_RECOVERY'
                  AND l.acquired_at =
                      o.lock_acquired_at
            )
            THEN RAISE(
                ABORT,
                'Journal lock ownership mismatch'
            )
        END;

        SELECT CASE
            WHEN NEW.status = 'MANUAL_ATTESTED'
             AND NOT EXISTS (
                SELECT 1
                FROM recovery_execution_operations
                WHERE operation_id = NEW.operation_id
                  AND stage = 'PRIMARY_FENCING'
             )
            THEN RAISE(
                ABORT,
                'Manual attestation requires primary fencing'
            )
        END;

        SELECT CASE
            WHEN NEW.revision <> COALESCE(
                (
                    SELECT MAX(revision) + 1
                    FROM recovery_execution_journal
                    WHERE operation_id =
                          NEW.operation_id
                ),
                0
            )
            THEN RAISE(
                ABORT,
                'Invalid journal revision sequence'
            )
        END;

        SELECT CASE
            WHEN NEW.revision > 0
             AND NOT EXISTS (
                SELECT 1
                FROM recovery_execution_journal AS p
                WHERE p.operation_id =
                      NEW.operation_id
                  AND p.revision = NEW.revision - 1
                  AND (
                    (
                        p.status = 'INTENT_RECORDED'
                        AND NEW.status IN (
                            'MANUAL_ATTESTED',
                            'DISPATCHING',
                            'HOLD',
                            'RECONCILE_REQUIRED'
                        )
                    )
                    OR
                    (
                        p.status = 'DISPATCHING'
                        AND NEW.status IN (
                            'RESULT_RECORDED',
                            'RECONCILE_REQUIRED',
                            'HOLD'
                        )
                    )
                    OR
                    (
                        p.status = 'RESULT_RECORDED'
                        AND NEW.status IN (
                            'VERIFIED',
                            'RECONCILE_REQUIRED',
                            'HOLD'
                        )
                    )
                    OR
                    (
                        p.status = 'RECONCILE_REQUIRED'
                        AND NEW.status = 'HOLD'
                    )
                  )
             )
            THEN RAISE(
                ABORT,
                'Invalid journal state transition'
            )
        END;
    END
    """,
)


REQUIRED_OBJECTS = {
    "recovery_execution_operations": "table",
    "recovery_execution_journal": "table",

    "idx_recovery_execution_operations_event":
        "index",

    "idx_recovery_execution_operations_incident":
        "index",

    "trg_recovery_execution_operation_no_update":
        "trigger",

    "trg_recovery_execution_operation_no_delete":
        "trigger",

    "trg_recovery_execution_journal_no_update":
        "trigger",

    "trg_recovery_execution_journal_no_delete":
        "trigger",

    "trg_recovery_execution_operation_insert_guard":
        "trigger",

    "trg_recovery_execution_journal_insert_guard":
        "trigger",
}


REQUIRED_BASE_COLUMNS = {
    "recovery_events": {
        "event_id",
        "incident_id",
        "incident_status",
        "failure_type",
        "status",
    },

    "recovery_execution_locks": {
        "lock_name",
        "event_id",
        "acquired_at",
    },
}


def _normalize_sql(value: str) -> str:
    return " ".join(
        value.strip().rstrip(";").split()
    ).replace(
        " IF NOT EXISTS ", " "
    )


def _expected_object_sql() -> dict:
    result = {}

    for statement in SCHEMA_STATEMENTS:
        words = statement.split()

        if words[:2] not in (
            ["CREATE", "TABLE"],
            ["CREATE", "INDEX"],
            ["CREATE", "TRIGGER"],
        ):
            raise RuntimeError(
                "Unexpected schema statement"
            )

        if words[2:5] != [
            "IF", "NOT", "EXISTS"
        ]:
            raise RuntimeError(
                "Unexpected schema declaration"
            )

        name = words[5]

        if name in result:
            raise RuntimeError(
                "Duplicate schema declaration"
            )

        result[name] = _normalize_sql(
            statement
        )

    if set(result) != set(REQUIRED_OBJECTS):
        raise RuntimeError(
            "Incomplete journal schema definition"
        )

    return result


def install_execution_journal_schema(
    connection: sqlite3.Connection,
) -> None:
    """Install schema in a caller-owned transaction.

    Does not open, commit, close, or roll back
    the supplied database connection.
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

    for table, required in (
        REQUIRED_BASE_COLUMNS.items()
    ):
        object_row = connection.execute(
            """
            SELECT type
            FROM main.sqlite_master
            WHERE name = ?
            """,
            (table,),
        ).fetchone()

        if object_row is None or object_row[0] != "table":
            raise RuntimeError(
                "Required base table is absent"
            )

        columns = {
            row[1]
            for row in connection.execute(
                f"PRAGMA main.table_info({table})"
            ).fetchall()
        }

        if not required.issubset(columns):
            raise RuntimeError(
                "Required base schema is incomplete"
            )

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

        existing.add(name)

        if (
            row[0] != expected_type
            or not isinstance(row[1], str)
            or _normalize_sql(row[1])
                != expected_sql[name]
        ):
            raise RuntimeError(
                "Existing journal schema conflicts"
            )

    if existing and existing != set(
        REQUIRED_OBJECTS
    ):
        raise RuntimeError(
            "Partial journal schema detected"
        )

    if not existing:
        for statement in SCHEMA_STATEMENTS:
            connection.execute(statement)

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

        if (
            row is None
            or row[0] != expected_type
            or not isinstance(row[1], str)
            or _normalize_sql(row[1])
                != expected_sql[name]
        ):
            raise RuntimeError(
                "Journal schema verification failed"
            )

    if not connection.in_transaction:
        raise RuntimeError(
            "Schema transaction was unexpectedly closed"
        )
