"""Append-only storage for PostgreSQL trust evidence.

Storage only. This repository does not authorize live execution
or establish the authenticity of infrastructure observations.
"""

import sqlite3
import hmac

from datetime import datetime, timezone, timedelta

from app.models.postgres_trust_evidence import (
    PostgresTrustEvidence,
    validate_identifier,
    validate_timestamp,
)


TABLE = "recovery_postgres_trust_evidence"

TABLE_SQL = """
CREATE TABLE recovery_postgres_trust_evidence (
    fencing_operation_id TEXT PRIMARY KEY NOT NULL,
    event_id TEXT NOT NULL,
    incident_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL UNIQUE,
    payload_json TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL
        CHECK(length(payload_sha256) = 64)
)
""".strip()

UPDATE_SQL = """
CREATE TRIGGER recovery_postgres_trust_no_update
BEFORE UPDATE ON recovery_postgres_trust_evidence
BEGIN
    SELECT RAISE(ABORT, 'Trust evidence is immutable');
END
""".strip()

DELETE_SQL = """
CREATE TRIGGER recovery_postgres_trust_no_delete
BEFORE DELETE ON recovery_postgres_trust_evidence
BEGIN
    SELECT RAISE(ABORT, 'Trust evidence is immutable');
END
""".strip()

INSERT_SQL = """
CREATE TRIGGER recovery_postgres_trust_no_replace
BEFORE INSERT ON recovery_postgres_trust_evidence
WHEN EXISTS (
    SELECT 1
    FROM recovery_postgres_trust_evidence
    WHERE fencing_operation_id = NEW.fencing_operation_id
       OR attempt_id = NEW.attempt_id
)
BEGIN
    SELECT RAISE(ABORT, 'Trust evidence already exists');
END
""".strip()

OBJECTS = {
    "recovery_postgres_trust_no_replace": (
        "trigger", INSERT_SQL
    ),
    TABLE: ("table", TABLE_SQL),
    "recovery_postgres_trust_no_update": (
        "trigger", UPDATE_SQL
    ),
    "recovery_postgres_trust_no_delete": (
        "trigger", DELETE_SQL
    ),
}


class PostgresTrustRepository:
    def __init__(self, *, connection, process_lock):
        if type(connection) is not sqlite3.Connection:
            raise TypeError("Invalid database connection")

        from app.core.recovery_process_lock import (
            RecoveryProcessLock,
        )

        if type(process_lock) is not RecoveryProcessLock:
            raise TypeError("Invalid recovery process lock")

        self._connection = connection
        self._process_lock = process_lock

    def _guard(self):
        self._assert_storage_context()

        if self._connection.in_transaction:
            raise RuntimeError("Idle connection required")

    def _assert_storage_context(self):
        self._process_lock.assert_owned()

        if self._connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError("Foreign keys required")

        databases = self._connection.execute(
            "PRAGMA database_list"
        ).fetchall()

        main = [
            row[2] for row in databases
            if row[1] == "main" and row[2]
        ]

        if len(main) != 1:
            raise PermissionError("Durable database required")

        import os
        from pathlib import Path

        actual = Path(main[0])
        path = actual.resolve()

        operational = os.environ.get(
            "ELDERBERRY_OPERATIONAL_TRUST_ENABLED"
        ) == "true"

        if operational:
            configured = os.environ.get(
                "ELDERBERRY_OPERATIONAL_TRUST_DB_PATH"
            )

            if not configured:
                raise PermissionError(
                    "Operational trust path required"
                )

            expected = Path(configured)

            if (
                not expected.is_absolute()
                or expected.is_symlink()
                or expected != expected.resolve()
                or actual != expected
                or not expected.is_file()
                or expected.name != "integration-recovery.db"
                or expected.stat().st_uid != os.geteuid()
                or expected.stat().st_mode & 0o077
                or expected.parent.stat().st_uid != os.geteuid()
                or expected.parent.stat().st_mode & 0o022
            ):
                raise PermissionError(
                    "Operational trust path rejected"
                )

        elif (
            not path.is_relative_to("/tmp")
            or not any(
                part.startswith("pytest-")
                for part in path.parts
            )
        ):
            raise PermissionError(
                "Isolated trust database required"
            )

        if any(
            row[1] not in ("main", "temp")
            for row in databases
        ):
            raise PermissionError(
                "Attached databases prohibited"
            )

    def _schema_objects(self):
        return {
            name: (kind, sql)
            for name, kind, sql in self._connection.execute(
                """
                SELECT name, type, sql
                FROM main.sqlite_master
                WHERE name IN (?, ?, ?, ?)
                """,
                tuple(OBJECTS),
            ).fetchall()
        }

    def _assert_schema(self):
        if self._schema_objects() != OBJECTS:
            raise PermissionError(
                "PostgreSQL trust schema mismatch"
            )

        shadow = self._connection.execute(
            """
            SELECT COUNT(*)
            FROM temp.sqlite_master
            WHERE name IN (?, ?, ?, ?)
            """,
            tuple(OBJECTS),
        ).fetchone()[0]

        if shadow:
            raise PermissionError(
                "Temporary trust schema shadowing"
            )

    def install_schema(self):
        self._guard()

        existing = self._schema_objects()

        if existing:
            self._assert_schema()
            return

        self._connection.execute("BEGIN IMMEDIATE")

        try:
            for sql in (
                TABLE_SQL,
                UPDATE_SQL,
                DELETE_SQL,
                INSERT_SQL,
            ):
                self._connection.execute(sql)

            self._assert_schema()
            self._process_lock.assert_owned()
            self._connection.commit()

        except BaseException:
            self._connection.rollback()
            raise

        self._guard()
        self._assert_schema()

    def record(self, *, evidence):
        self._guard()
        self._assert_schema()

        self._connection.execute("BEGIN IMMEDIATE")

        try:
            saved = self._record_in_transaction(
                evidence=evidence,
            )

            self._process_lock.assert_owned()
            self._connection.commit()

        except BaseException:
            self._connection.rollback()
            raise

        restored = self.load(
            fencing_operation_id=(
                saved.fencing_operation_id
            )
        )

        if restored != saved:
            raise RuntimeError(
                "Trust evidence readback mismatch"
            )

        return restored

    def _assert_transaction_context(self):
        self._assert_storage_context()

        if not self._connection.in_transaction:
            raise RuntimeError(
                "Active trust transaction required"
            )

        self._assert_schema()

    def _record_in_transaction(self, *, evidence):
        """Persist evidence without owning the commit."""
        self._assert_transaction_context()

        if type(evidence) is not PostgresTrustEvidence:
            raise TypeError("Invalid trust evidence")

        # Reconstruct to detect malformed frozen instances.
        evidence = PostgresTrustEvidence.from_json(
            evidence.canonical_json()
        )

        now = datetime.now(timezone.utc)

        if not (
            timedelta(0)
            <= now - evidence.observed_at
            <= timedelta(seconds=30)
        ):
            raise PermissionError(
                "Stale or future trust observation"
            )

        if not (
            timedelta(0)
            <= now - evidence.recorded_at
            <= timedelta(seconds=30)
        ):
            raise PermissionError(
                "Invalid trust recording timestamp"
            )

        self._connection.execute(
            """
            INSERT INTO main.recovery_postgres_trust_evidence
            (
                fencing_operation_id,
                event_id,
                incident_id,
                attempt_id,
                payload_json,
                payload_sha256
            )
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                evidence.fencing_operation_id,
                evidence.event_id,
                evidence.incident_id,
                evidence.attempt_id,
                evidence.canonical_json(),
                evidence.digest(),
            ),
        )


        saved = self._load_in_transaction(
            fencing_operation_id=(
                evidence.fencing_operation_id
            )
        )

        if saved != evidence:
            raise RuntimeError(
                "Trust evidence readback mismatch"
            )

        self._assert_transaction_context()

        return saved
    def load(self, *, fencing_operation_id):
        self._guard()
        self._assert_schema()

        self._connection.execute("BEGIN")

        try:
            evidence = self._load_in_transaction(
                fencing_operation_id=(
                    fencing_operation_id
                )
            )

            self._process_lock.assert_owned()
            self._connection.commit()

        except BaseException:
            self._connection.rollback()
            raise

        self._guard()
        self._assert_schema()

        return evidence

    def _load_in_transaction(self, *, fencing_operation_id):
        self._assert_transaction_context()

        validate_identifier(fencing_operation_id)

        row = self._connection.execute(
            """
            SELECT event_id,
                   incident_id,
                   attempt_id,
                   payload_json,
                   payload_sha256
            FROM main.recovery_postgres_trust_evidence
            WHERE fencing_operation_id = ?
            """,
            (fencing_operation_id,),
        ).fetchone()

        if row is None:
            raise PermissionError(
                "Durable PostgreSQL trust evidence required"
            )

        evidence = PostgresTrustEvidence.from_json(row[3])

        if not hmac.compare_digest(
            evidence.digest(), row[4]
        ):
            raise PermissionError(
                "PostgreSQL trust evidence digest mismatch"
            )

        if (
            evidence.fencing_operation_id
                != fencing_operation_id
            or evidence.event_id != row[0]
            or evidence.incident_id != row[1]
            or evidence.attempt_id != row[2]
        ):
            raise PermissionError(
                "PostgreSQL trust evidence identity mismatch"
            )

        if evidence.recorded_at > datetime.now(timezone.utc):
            raise PermissionError(
                "Future trust evidence"
            )

        self._assert_transaction_context()

        return evidence

    def resolve(
        self,
        *,
        fencing_operation_id,
        event_id,
        incident_id,
        attempt_id,
        lock_acquired_at,
        cluster_uid,
        database_target_id,
        fencing_requested_at,
    ):
        evidence = self.load(
            fencing_operation_id=fencing_operation_id,
        )

        expected = {
            "event_id": event_id,
            "incident_id": incident_id,
            "attempt_id": attempt_id,
            "lock_acquired_at": validate_timestamp(
                lock_acquired_at
            ),
            "cluster_uid": cluster_uid,
            "database_target_id": database_target_id,
        }

        for name, value in expected.items():
            if getattr(evidence, name) != value:
                raise PermissionError(
                    "PostgreSQL trust context mismatch"
                )

        fencing_requested_at = validate_timestamp(
            fencing_requested_at
        )

        if not (
            timedelta(0)
            <= fencing_requested_at - evidence.recorded_at
            <= timedelta(seconds=30)
        ):
            raise PermissionError(
                "Pre-fencing trust chronology mismatch"
            )

        if not (
            timedelta(0)
            <= fencing_requested_at - evidence.observed_at
            <= timedelta(seconds=30)
        ):
            raise PermissionError(
                "Pre-fencing observation expired"
            )

        if fencing_requested_at > datetime.now(timezone.utc):
            raise PermissionError(
                "Future fencing request"
            )

        self._guard()

        return evidence.system_identifier
