import sqlite3
from datetime import datetime, timezone


class CloudflareSubmissionStore:
    """Durable DNS submission records; grants no dispatch authority."""

    def __init__(self, *, connection):
        if type(connection) is not sqlite3.Connection:
            raise TypeError("Invalid database connection")

        self.connection = connection

    def _assert_idle(self):
        if self.connection.in_transaction:
            raise RuntimeError("Active database transaction")

        if self.connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

    def install_schema(self):
        self._assert_idle()

        with self.connection:
            self.connection.execute("""
                CREATE TABLE IF NOT EXISTS
                    cloudflare_live_submissions (
                    operation_id TEXT PRIMARY KEY NOT NULL,
                    event_id TEXT NOT NULL,
                    incident_id TEXT NOT NULL,
                    request_json TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    state TEXT NOT NULL CHECK (
                        state IN (
                            'SUBMISSION_STARTED',
                            'RECEIPT_RECORDED',
                            'RECONCILE_REQUIRED'
                        )
                    ),
                    receipt_json TEXT,
                    FOREIGN KEY (operation_id)
                        REFERENCES recovery_execution_operations(
                            operation_id
                        )
                )
            """)

    def record_started(self, *, request):
        self._assert_idle()

        with self.connection:
            self.connection.execute(
                "BEGIN IMMEDIATE"
            )

            self.connection.execute("""
                INSERT INTO cloudflare_live_submissions (
                    operation_id,
                    event_id,
                    incident_id,
                    request_json,
                    started_at,
                    state
                )
                VALUES (?, ?, ?, ?, ?, 'SUBMISSION_STARTED')
            """, (
                request.operation_id,
                request.event_id,
                request.incident_id,
                request.model_dump_json(),
                datetime.now(timezone.utc).isoformat(),
            ))

    def record_outcome(
        self, *, request, receipt_json=None
    ):
        self._assert_idle()

        state = (
            "RECEIPT_RECORDED"
            if receipt_json is not None
            else "RECONCILE_REQUIRED"
        )

        with self.connection:
            self.connection.execute(
                "BEGIN IMMEDIATE"
            )

            cursor = self.connection.execute("""
                UPDATE cloudflare_live_submissions
                SET state = ?, receipt_json = ?
                WHERE operation_id = ?
                  AND event_id = ?
                  AND incident_id = ?
                  AND request_json = ?
                  AND state = 'SUBMISSION_STARTED'
            """, (
                state,
                receipt_json,
                request.operation_id,
                request.event_id,
                request.incident_id,
                request.model_dump_json(),
            ))

            if cursor.rowcount != 1:
                raise RuntimeError(
                    "Submission identity or state mismatch"
                )

    def read(self, *, operation_id):
        return self.connection.execute("""
            SELECT state, receipt_json
            FROM cloudflare_live_submissions
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()
