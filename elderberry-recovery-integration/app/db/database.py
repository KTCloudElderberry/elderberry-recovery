import os
import sqlite3
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parents[2]
DB_PATH = Path(
    os.environ.get(
        "ELDERBERRY_DB_PATH",
        str(BASE_DIR / "recovery.db"),
    )
)


def get_connection():
    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def init_db():
    with get_connection() as connection:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS recovery_events (
                event_id TEXT PRIMARY KEY,
                incident_id TEXT,
                failure_type TEXT NOT NULL,
                source TEXT NOT NULL,
                detected_at TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                reason TEXT NOT NULL DEFAULT ''
            )
        """)


        # Migrate existing databases without deleting historical events.
        columns = {
            row["name"]
            for row in connection.execute(
                "PRAGMA table_info(recovery_events)"
            ).fetchall()
        }

        if "incident_id" not in columns:
            connection.execute(
                "ALTER TABLE recovery_events "
                "ADD COLUMN incident_id TEXT"
            )

        connection.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS
            ux_recovery_events_incident_id
            ON recovery_events(incident_id)
        """)

        # Incident lifecycle is independent of recovery execution status.
        incident_columns = {
            row["name"]
            for row in connection.execute(
                "PRAGMA table_info(recovery_events)"
            ).fetchall()
        }

        lifecycle_columns = {
            "incident_status": "TEXT NOT NULL DEFAULT 'OPEN'",
            "closed_at": "TEXT",
            "closed_by": "TEXT",
            "close_reason": "TEXT",
        }

        for column, definition in lifecycle_columns.items():
            if column not in incident_columns:
                connection.execute(
                    f"ALTER TABLE recovery_events "
                    f"ADD COLUMN {column} {definition}"
                )


        connection.execute("""
            CREATE TABLE IF NOT EXISTS diagnosis_event_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                external_event_id TEXT NOT NULL UNIQUE,
                incident_id TEXT NOT NULL,
                recovery_event_id TEXT NOT NULL,
                failure_type TEXT NOT NULL,
                source TEXT NOT NULL,
                detected_at TEXT NOT NULL,
                received_at TEXT NOT NULL
                    DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (recovery_event_id)
                    REFERENCES recovery_events(event_id)
            )
        """)

        connection.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_diagnosis_history_incident_id
            ON diagnosis_event_history(incident_id)
        """)

        # Preserve diagnosis evidence for every external diagnosis event.
        # Existing history rows remain valid with NULL evidence fields.
        diagnosis_columns = {
            row["name"]
            for row in connection.execute(
                "PRAGMA table_info(diagnosis_event_history)"
            ).fetchall()
        }

        diagnosis_field_definitions = {
            "diagnosis_result_json": "TEXT",
            "evidence_json": "TEXT",
            "replication_lag_seconds": "REAL",
            "ready_pods": "INTEGER",
            "desired_pods": "INTEGER",
            "context_json": "TEXT",
            "status": (
                "TEXT NOT NULL DEFAULT 'firing' "
                "CHECK (status IN ('firing', 'resolved'))"
            ),
            "resolved_at": "TEXT",
            "payload_sha256": "TEXT",
        }

        for column, definition in diagnosis_field_definitions.items():
            if column not in diagnosis_columns:
                connection.execute(
                    f"ALTER TABLE diagnosis_event_history "
                    f"ADD COLUMN {column} {definition}"
                )


        connection.execute("""
            CREATE TABLE IF NOT EXISTS recovery_audit_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                from_status TEXT,
                to_status TEXT NOT NULL,
                reason TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                FOREIGN KEY (event_id)
                    REFERENCES recovery_events(event_id)
            )
        """)

        connection.execute("""
            CREATE TABLE IF NOT EXISTS incident_lifecycle_audit_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                from_status TEXT NOT NULL,
                to_status TEXT NOT NULL,
                actor TEXT NOT NULL,
                reason TEXT NOT NULL,
                created_at TEXT NOT NULL,
                FOREIGN KEY (event_id)
                    REFERENCES recovery_events(event_id)
            )
        """)

        connection.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_incident_lifecycle_audit_event_id
            ON incident_lifecycle_audit_logs(event_id)
        """)

        # Store HOLD reevaluation decisions separately from state transitions.
        connection.execute("""
            CREATE TABLE IF NOT EXISTS incident_reevaluation_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                actor TEXT NOT NULL,
                result TEXT NOT NULL
                    CHECK (result IN ('BLOCKED', 'HOLD', 'ELIGIBLE')),
                reason TEXT NOT NULL,
                created_at TEXT NOT NULL,
                FOREIGN KEY (event_id)
                    REFERENCES recovery_events(event_id)
            )
        """)

        connection.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_incident_reevaluation_event_id
            ON incident_reevaluation_logs(event_id)
        """)

        connection.execute("""
            CREATE TABLE IF NOT EXISTS recovery_execution_locks (
                lock_name TEXT PRIMARY KEY,
                event_id TEXT NOT NULL UNIQUE,
                acquired_at TEXT NOT NULL,
                FOREIGN KEY (event_id)
                    REFERENCES recovery_events(event_id)
            )
        """)

        connection.execute("""
            CREATE TABLE IF NOT EXISTS recovery_notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                notification_type TEXT NOT NULL
                    DEFAULT 'RECOVERY_HOLD',
                message TEXT NOT NULL,
                delivery_status TEXT NOT NULL
                    DEFAULT 'PENDING',
                attempt_count INTEGER NOT NULL
                    DEFAULT 0,
                created_at TEXT NOT NULL,
                sent_at TEXT,
                acknowledged_at TEXT,
                last_error TEXT,
                FOREIGN KEY (event_id)
                    REFERENCES recovery_events(event_id)
            )
        """)


        # Install the execution journal in the existing
        # database initialization transaction.
        from app.db.recovery_execution_journal_schema import (
            install_execution_journal_schema,
        )

        if not connection.in_transaction:
            connection.execute("BEGIN IMMEDIATE")

        install_execution_journal_schema(connection)

        # Durable independent stage evidence.
        connection.execute('CREATE TABLE IF NOT EXISTS\n                    recovery_stage_evidence (\n                    operation_id TEXT PRIMARY KEY,\n                    journal_revision INTEGER NOT NULL,\n                    payload_json TEXT NOT NULL,\n                    payload_sha256 TEXT NOT NULL,\n                    FOREIGN KEY(operation_id)\n                        REFERENCES recovery_execution_operations(\n                            operation_id\n                        )\n                )')

        from app.db.aws_fencing_record_repository import (
            AWSFencingRecordRepository,
        )
        from app.db.aws_polling_repository import (
            AWSPollingRepository,
        )

        AWSFencingRecordRepository(
            connection
        ).install_schema()

        AWSPollingRepository(
            connection
        ).install_schema()



def init_worker_runtime_schema(
    *,
    connection,
    process_lock,
):
    """Initialize lock-owned worker storage."""

    import sqlite3

    from app.core.recovery_process_lock import (
        RecoveryProcessLock,
    )
    from app.db.aws_fencing_record_repository import (
        AWSFencingRecordRepository,
    )
    from app.db.aws_polling_repository import (
        AWSPollingRepository,
    )
    from app.db.aws_submission_guard import (
        AWSSubmissionGuard,
    )

    if type(connection) is not sqlite3.Connection:
        raise TypeError("SQLite connection required")

    if type(process_lock) is not RecoveryProcessLock:
        raise TypeError("Recovery process lock required")

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise RuntimeError(
            "Foreign key enforcement required"
        )

    from pathlib import Path

    main_paths = [
        row[2]
        for row in connection.execute("PRAGMA database_list")
        if row[1] == "main"
    ]

    integration_database = (
        Path.home()
        / "elderberry-recovery-integration"
        / "runtime"
        / "integration-recovery.db"
    )

    manual_runtime = (
        len(main_paths) == 1
        and bool(main_paths[0])
        and Path(main_paths[0]) == integration_database
        and Path(main_paths[0]).resolve() == integration_database
    )

    if not manual_runtime:
        guard = AWSSubmissionGuard(
            connection=connection,
            process_lock=process_lock,
        )
        guard.install_schema()

    process_lock.assert_owned()

    connection.execute("BEGIN IMMEDIATE")

    try:

        AWSFencingRecordRepository(
            connection
        ).install_schema()

        AWSPollingRepository(
            connection
        ).install_schema()

        process_lock.assert_owned()

        connection.commit()

    except BaseException:

        connection.rollback()
        raise
