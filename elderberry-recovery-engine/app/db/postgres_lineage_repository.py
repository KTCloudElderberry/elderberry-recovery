"""Isolated PostgreSQL lineage baseline storage.

Stored observations do not authorize infrastructure
mutations or establish live trust authority.
"""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.services.postgres_lineage_validation import (
    validate_lineage_pair,
    _identifier,
    _timestamp,
)


TABLE = "recovery_postgres_lineage_baselines"

TABLE_SQL = """
CREATE TABLE recovery_postgres_lineage_baselines (
    baseline_id TEXT PRIMARY KEY NOT NULL,
    fencing_target_id TEXT NOT NULL,
    cluster_uid TEXT NOT NULL,
    database_target_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL
        CHECK(length(payload_sha256) = 64)
)
""".strip()

UPDATE_SQL = """
CREATE TRIGGER recovery_lineage_no_update
BEFORE UPDATE ON recovery_postgres_lineage_baselines
BEGIN
    SELECT RAISE(ABORT, 'Immutable lineage baseline');
END
""".strip()

DELETE_SQL = """
CREATE TRIGGER recovery_lineage_no_delete
BEFORE DELETE ON recovery_postgres_lineage_baselines
BEGIN
    SELECT RAISE(ABORT, 'Immutable lineage baseline');
END
""".strip()

INSERT_SQL = """
CREATE TRIGGER recovery_lineage_no_replace
BEFORE INSERT ON recovery_postgres_lineage_baselines
WHEN EXISTS (
    SELECT 1
    FROM recovery_postgres_lineage_baselines
    WHERE baseline_id = NEW.baseline_id
)
BEGIN
    SELECT RAISE(ABORT, 'Lineage baseline already exists');
END
""".strip()

SCHEMA = {
    TABLE: ("table", TABLE_SQL),
    "recovery_lineage_no_update": (
        "trigger", UPDATE_SQL,
    ),
    "recovery_lineage_no_delete": (
        "trigger", DELETE_SQL,
    ),
    "recovery_lineage_no_replace": (
        "trigger", INSERT_SQL,
    ),
}


class PostgresLineageRepositoryError(PermissionError):
    pass


def _text(value):
    if (
        type(value) is not str
        or not 1 <= len(value) <= 512
        or any(
            char.isspace() or ord(char) < 33
            for char in value
        )
    ):
        raise PostgresLineageRepositoryError(
            "INVALID_LINEAGE_TARGET"
        )

    return value


@dataclass(frozen=True)
class PostgresLineageBaseline:
    baseline_id: str
    fencing_target_id: str
    cluster_uid: str
    database_target_id: str
    system_identifier: str
    aws_checked_at: str
    onprem_checked_at: str
    validated_at: str
    recorded_at: str

    def __post_init__(self):
        for value in (
            self.baseline_id,
            self.fencing_target_id,
            self.cluster_uid,
            self.database_target_id,
        ):
            _text(value)

        _identifier(self.system_identifier)

        aws = _timestamp(self.aws_checked_at)
        onprem = _timestamp(self.onprem_checked_at)
        validated = _timestamp(self.validated_at)
        recorded = _timestamp(self.recorded_at)

        if not (
            max(aws, onprem)
            <= validated
            <= recorded
        ):
            raise PostgresLineageRepositoryError(
                "INVALID_BASELINE_CHRONOLOGY"
            )

        if (
            validated - min(aws, onprem)
            > timedelta(seconds=30)
            or recorded - validated
            > timedelta(seconds=30)
        ):
            raise PostgresLineageRepositoryError(
                "BASELINE_RECORDING_WINDOW_EXPIRED"
            )

    def canonical_json(self):
        return json.dumps(
            vars(self),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )

    def digest(self):
        return hashlib.sha256(
            self.canonical_json().encode("utf-8")
        ).hexdigest()

    @classmethod
    def from_json(cls, payload):
        try:
            result = cls(**json.loads(payload))
        except (TypeError, ValueError) as exc:
            raise PostgresLineageRepositoryError(
                "INVALID_BASELINE_PAYLOAD"
            ) from exc

        if result.canonical_json() != payload:
            raise PostgresLineageRepositoryError(
                "NONCANONICAL_BASELINE_PAYLOAD"
            )

        return result


class PostgresLineageRepository:

    def __init__(self, *, connection, process_lock):
        self._connection = connection
        self._process_lock = process_lock

        # Reuse the existing isolated database boundary.
        self._guard_repository = PostgresTrustRepository(
            connection=connection,
            process_lock=process_lock,
        )

    def _guard(self):
        self._guard_repository._guard()

        placeholders = ",".join(
            "?" for _ in SCHEMA
        )

        shadow = self._connection.execute(
            f"""
            SELECT name
            FROM sqlite_temp_master
            WHERE name IN ({placeholders})
            """,
            tuple(SCHEMA),
        ).fetchone()

        if shadow is not None:
            raise PostgresLineageRepositoryError(
                "TEMP_SCHEMA_SHADOW"
            )

    def _schema_objects(self):
        placeholders = ",".join(
            "?" for _ in SCHEMA
        )

        rows = self._connection.execute(
            f"""
            SELECT name, type, sql
            FROM main.sqlite_master
            WHERE name IN ({placeholders})
            """,
            tuple(SCHEMA),
        ).fetchall()

        return {
            name: (kind, sql)
            for name, kind, sql in rows
        }

    def _assert_schema(self):
        if self._schema_objects() != SCHEMA:
            raise PostgresLineageRepositoryError(
                "LINEAGE_SCHEMA_MISMATCH"
            )

        triggers = {
            row[0]
            for row in self._connection.execute(
                """
                SELECT name
                FROM main.sqlite_master
                WHERE type = 'trigger'
                  AND tbl_name = ?
                """,
                (TABLE,),
            )
        }

        if triggers != set(SCHEMA) - {TABLE}:
            raise PostgresLineageRepositoryError(
                "UNEXPECTED_LINEAGE_TRIGGER"
            )

    def install_schema(self):
        self._guard()

        connection = self._connection
        connection.execute("BEGIN IMMEDIATE")

        try:
            existing = self._schema_objects()

            if not existing:
                for _, sql in SCHEMA.values():
                    connection.execute(sql)

            self._assert_schema()
            self._process_lock.assert_owned()
            connection.commit()

        except Exception:
            connection.rollback()
            raise

        self._guard()
        self._assert_schema()

    def record_pair(
        self,
        *,
        aws,
        onprem,
        fencing_target_id,
        cluster_uid,
        database_target_id,
    ):
        self._guard()
        self._assert_schema()

        for value in (
            fencing_target_id,
            cluster_uid,
            database_target_id,
        ):
            _text(value)

        validated = validate_lineage_pair(
            aws=aws,
            onprem=onprem,
        )

        now = datetime.now(timezone.utc)

        baseline = PostgresLineageBaseline(
            baseline_id=str(uuid4()),
            fencing_target_id=fencing_target_id,
            cluster_uid=cluster_uid,
            database_target_id=database_target_id,
            system_identifier=(
                validated.system_identifier
            ),
            aws_checked_at=(
                validated.aws_checked_at.isoformat()
            ),
            onprem_checked_at=(
                validated.onprem_checked_at.isoformat()
            ),
            validated_at=(
                validated.validated_at.isoformat()
            ),
            recorded_at=now.isoformat(),
        )

        self._guard()

        connection = self._connection
        connection.execute("BEGIN IMMEDIATE")

        try:
            self._assert_schema()

            connection.execute(
                """
                INSERT INTO
                    main.recovery_postgres_lineage_baselines
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    baseline.baseline_id,
                    baseline.fencing_target_id,
                    baseline.cluster_uid,
                    baseline.database_target_id,
                    baseline.canonical_json(),
                    baseline.digest(),
                ),
            )

            self._process_lock.assert_owned()
            connection.commit()

        except Exception:
            connection.rollback()
            raise

        restored = self.load(
            baseline_id=baseline.baseline_id,
            fencing_target_id=fencing_target_id,
            cluster_uid=cluster_uid,
            database_target_id=database_target_id,
        )

        if restored != baseline:
            raise PostgresLineageRepositoryError(
                "LINEAGE_READBACK_MISMATCH"
            )

        return restored

    def load(
        self,
        *,
        baseline_id,
        fencing_target_id,
        cluster_uid,
        database_target_id,
    ):
        self._guard()
        self._assert_schema()

        expected = (
            _text(baseline_id),
            _text(fencing_target_id),
            _text(cluster_uid),
            _text(database_target_id),
        )

        row = self._connection.execute(
            """
            SELECT baseline_id,
                   fencing_target_id,
                   cluster_uid,
                   database_target_id,
                   payload_json,
                   payload_sha256
            FROM main.recovery_postgres_lineage_baselines
            WHERE baseline_id = ?
            """,
            (baseline_id,),
        ).fetchone()

        if row is None:
            raise PostgresLineageRepositoryError(
                "LINEAGE_BASELINE_UNAVAILABLE"
            )

        if tuple(row[:4]) != expected:
            raise PostgresLineageRepositoryError(
                "LINEAGE_TARGET_MISMATCH"
            )

        payload, digest = row[4:]

        if (
            type(payload) is not str
            or hashlib.sha256(
                payload.encode("utf-8")
            ).hexdigest() != digest
        ):
            raise PostgresLineageRepositoryError(
                "LINEAGE_DIGEST_MISMATCH"
            )

        baseline = PostgresLineageBaseline.from_json(
            payload
        )

        if (
            baseline.baseline_id,
            baseline.fencing_target_id,
            baseline.cluster_uid,
            baseline.database_target_id,
        ) != expected:
            raise PostgresLineageRepositoryError(
                "LINEAGE_PAYLOAD_TARGET_MISMATCH"
            )

        if (
            _timestamp(baseline.recorded_at)
            > datetime.now(timezone.utc)
        ):
            raise PostgresLineageRepositoryError(
                "FUTURE_LINEAGE_BASELINE"
            )

        self._guard()
        self._assert_schema()

        return baseline
