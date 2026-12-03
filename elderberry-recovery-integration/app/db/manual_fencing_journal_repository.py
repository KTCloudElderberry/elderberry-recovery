"""Durable administrator-attested fencing evidence.

Storage alone does not authorize infrastructure execution.
"""

import hashlib
import sqlite3

from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)


class ManualFencingJournalRepository:

    def __init__(self, *, connection, process_lock):
        if not isinstance(connection, sqlite3.Connection):
            raise TypeError("SQLite connection required")

        self._connection = connection
        self._process_lock = process_lock

        self._assert_context()

    def _assert_context(self):
        self._process_lock.assert_owned()

        if self._connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

        if self._connection.execute("""
            SELECT name
            FROM sqlite_temp_master
            WHERE type IN ('table', 'view', 'trigger')
            LIMIT 1
        """).fetchone() is not None:
            raise RuntimeError("Temporary objects prohibited")

    def _assert_transaction(self):
        self._assert_context()

        if not self._connection.in_transaction:
            raise RuntimeError("Active transaction required")

    def install_schema(self):
        self._assert_transaction()

        self._connection.execute("""
            CREATE TABLE IF NOT EXISTS
            main.manual_fencing_execution_journal (
                operation_id TEXT PRIMARY KEY,
                event_id TEXT NOT NULL,
                incident_id TEXT NOT NULL,
                attempt_id TEXT NOT NULL,
                lock_acquired_at TEXT NOT NULL,
                baseline_id TEXT NOT NULL,
                evidence_id TEXT NOT NULL UNIQUE,
                payload_json TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                UNIQUE (
                    event_id,
                    incident_id,
                    lock_acquired_at
                ),
                FOREIGN KEY(event_id)
                    REFERENCES recovery_events(event_id)
            )
        """)

        for action in ("UPDATE", "DELETE"):
            self._connection.execute(f"""
                CREATE TRIGGER IF NOT EXISTS
                main.manual_fencing_journal_no_{action.lower()}
                BEFORE {action}
                ON manual_fencing_execution_journal
                BEGIN
                    SELECT RAISE(
                        ABORT,
                        'Immutable manual fencing journal'
                    );
                END
            """)

    def _assert_active_binding(self, evidence):
        operation = evidence.operation

        from app.db.manual_fencing_journal_source_guard import (
            _generation_binding_query,
        )

        binding_query = _generation_binding_query(
            self._connection
        )

        rows = self._connection.execute(f"""
            SELECT l.acquired_at, b.baseline_id
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            JOIN ({binding_query}) AS b
              ON b.event_id = e.event_id
             AND b.incident_id = e.incident_id
             AND b.lock_acquired_at = l.acquired_at
            WHERE e.event_id = ?
              AND e.incident_id = ?
              AND e.incident_status = 'OPEN'
              AND e.failure_type = 'SITE_OUTAGE'
              AND e.status IN (
                  'HOLD', 'VALIDATING',
                  'RECOVERING', 'VERIFYING'
              )
              AND l.lock_name = 'GLOBAL_RECOVERY'
        """, (
            operation.event_id,
            operation.incident_id,
        )).fetchall()

        if len(rows) != 1:
            raise RuntimeError("Unique recovery binding required")

        from datetime import datetime

        if (
            datetime.fromisoformat(rows[0][0])
                != operation.lock_acquired_at
            or rows[0][1] != evidence.baseline_id
        ):
            raise RuntimeError("Recovery binding mismatch")

    def _record_in_transaction(self, *, evidence):
        self._assert_transaction()

        if type(evidence) is not ManualFencingJournalEvidence:
            raise TypeError("Invalid manual fencing evidence")

        evidence = ManualFencingJournalEvidence.model_validate(
            evidence.model_dump()
        )

        self._assert_active_binding(evidence)

        from app.db.manual_fencing_journal_source_guard import (
            assert_manual_fencing_sources,
        )

        assert_manual_fencing_sources(
            connection=self._connection,
            process_lock=self._process_lock,
            evidence=evidence,
        )

        operation = evidence.operation
        payload = evidence.model_dump_json()

        digest = hashlib.sha256(
            payload.encode("utf-8")
        ).hexdigest()

        self._connection.execute("""
            INSERT INTO main.manual_fencing_execution_journal (
                operation_id,
                event_id,
                incident_id,
                attempt_id,
                lock_acquired_at,
                baseline_id,
                evidence_id,
                payload_json,
                payload_sha256
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            operation.operation_id,
            operation.event_id,
            operation.incident_id,
            operation.attempt_id,
            operation.lock_acquired_at.isoformat(),
            evidence.baseline_id,
            evidence.evidence_id,
            payload,
            digest,
        ))

        restored = self.load(operation.operation_id)

        if restored != evidence:
            raise RuntimeError("Manual journal readback mismatch")

        assert_manual_fencing_sources(
            connection=self._connection,
            process_lock=self._process_lock,
            evidence=restored,
        )

        self._assert_transaction()

        return restored

    def load(self, operation_id):
        self._assert_context()

        row = self._connection.execute("""
            SELECT operation_id,
                   event_id,
                   incident_id,
                   attempt_id,
                   lock_acquired_at,
                   baseline_id,
                   evidence_id,
                   payload_json,
                   payload_sha256
            FROM main.manual_fencing_execution_journal
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()

        if row is None:
            raise RuntimeError("Manual fencing journal missing")

        payload, digest = row[7:]

        if hashlib.sha256(
            payload.encode("utf-8")
        ).hexdigest() != digest:
            raise RuntimeError("Manual journal checksum mismatch")

        evidence = (
            ManualFencingJournalEvidence.model_validate_json(
                payload
            )
        )

        operation = evidence.operation

        expected = (
            operation.operation_id,
            operation.event_id,
            operation.incident_id,
            operation.attempt_id,
            operation.lock_acquired_at.isoformat(),
            evidence.baseline_id,
            evidence.evidence_id,
        )

        if tuple(row[:7]) != expected:
            raise RuntimeError("Manual journal identity mismatch")

        self._assert_context()

        return evidence
