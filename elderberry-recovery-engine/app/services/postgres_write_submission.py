"""Durable write submission records.

No PostgreSQL connection, SQL mutation authority, retry
authority or DNS transition authority is granted here.
"""

import sqlite3

from datetime import datetime, timedelta, timezone
from uuid import UUID

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionResult,
    PostgresWriteExecutionStatus,
)


class PostgresWriteSubmissionRepository:

    def __init__(
        self,
        *,
        connection,
        process_lock,
    ):
        if type(connection) is not sqlite3.Connection:
            raise TypeError("Invalid execution database")

        self._connection = connection
        self._process_lock = process_lock

    def _guard(self):
        from app.core.recovery_runtime_database import (
            validate_execution_database,
        )

        self._process_lock.assert_owned()

        validate_execution_database(
            connection=self._connection,
            process_lock=self._process_lock,
        )

        if self._connection.in_transaction:
            raise RuntimeError(
                "Execution database must be idle"
            )

        if self._connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError(
                "Foreign keys must be enabled"
            )

    @staticmethod
    def _request(request):
        if type(request) is not PostgresWriteRequest:
            raise TypeError("Invalid write request")

        request = PostgresWriteRequest.model_validate(
            request.model_dump()
        )

        for value in (
            request.operation_id,
            request.promotion_operation_id,
            request.fencing_operation_id,
        ):
            identity = UUID(value)

            if str(identity) != value or identity.int == 0:
                raise ValueError(
                    "Invalid operation identity"
                )

        return request

    def _transaction(self, callback):
        self._guard()

        connection = self._connection

        connection.execute("BEGIN IMMEDIATE")

        try:
            result = callback(connection)

            self._process_lock.assert_owned()

            connection.commit()

            return result

        except BaseException:
            connection.rollback()
            raise

    def install_schema(self):
        def install(connection):
            connection.execute("""
                CREATE TABLE IF NOT EXISTS
                    main.postgres_write_submissions (
                    operation_id TEXT PRIMARY KEY,
                    event_id TEXT NOT NULL UNIQUE,
                    incident_id TEXT NOT NULL UNIQUE,
                    promotion_operation_id TEXT NOT NULL UNIQUE,
                    fencing_operation_id TEXT NOT NULL UNIQUE,
                    probe_token TEXT NOT NULL UNIQUE,
                    request_json TEXT NOT NULL,
                    state TEXT NOT NULL CHECK (
                        state IN (
                            'SUBMISSION_STARTED',
                            'COMMIT_RECORDED',
                            'RECONCILE_REQUIRED'
                        )
                    ),
                    result_json TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

        self._transaction(install)

    def reserve(self, *, request):
        request = self._request(request)

        now = datetime.now(timezone.utc)

        if not (
            timedelta(0)
            <= now - request.requested_at
            <= timedelta(seconds=30)
        ):
            raise PermissionError(
                "Write request is stale"
            )

        def insert(connection):
            unresolved = connection.execute("""
                SELECT 1
                FROM main.postgres_write_submissions
                WHERE state IN (
                    'SUBMISSION_STARTED',
                    'RECONCILE_REQUIRED'
                )
                LIMIT 1
            """).fetchone()

            if unresolved is not None:
                raise PermissionError(
                    "Unresolved write submission exists"
                )

            connection.execute("""
                INSERT INTO main.postgres_write_submissions (
                    operation_id,
                    event_id,
                    incident_id,
                    promotion_operation_id,
                    fencing_operation_id,
                    probe_token,
                    request_json,
                    state,
                    created_at,
                    updated_at
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?,
                    'SUBMISSION_STARTED', ?, ?
                )
            """, (
                request.operation_id,
                request.event_id,
                request.incident_id,
                request.promotion_operation_id,
                request.fencing_operation_id,
                request.probe_token,
                request.model_dump_json(),
                now.isoformat(),
                now.isoformat(),
            ))

        self._transaction(insert)

    def load(self, *, request):
        request = self._request(request)

        self._guard()

        row = self._connection.execute("""
            SELECT request_json, state, result_json
            FROM main.postgres_write_submissions
            WHERE operation_id = ?
        """, (request.operation_id,)).fetchone()

        if row is None:
            return None

        if PostgresWriteRequest.model_validate_json(
            row[0]
        ) != request:
            raise RuntimeError(
                "Durable write request mismatch"
            )

        result = None

        if row[2] is not None:
            result = (
                PostgresWriteExecutionResult
                .model_validate_json(row[2])
            )

            if result.request != request:
                raise RuntimeError(
                    "Durable write result mismatch"
                )

        if row[1] == "COMMIT_RECORDED":
            if (
                result is None
                or result.status
                is not PostgresWriteExecutionStatus.COMMITTED
            ):
                raise RuntimeError(
                    "Durable commit result unavailable"
                )

        elif row[1] == "SUBMISSION_STARTED":
            if result is not None:
                raise RuntimeError(
                    "Unexpected pending write result"
                )

        elif row[1] != "RECONCILE_REQUIRED":
            raise RuntimeError(
                "Invalid durable submission state"
            )

        self._process_lock.assert_owned()

        return row[1], result

    def record_commit(self, *, request, result):
        request = self._request(request)

        if type(result) is not PostgresWriteExecutionResult:
            raise TypeError("Invalid execution result")

        result = PostgresWriteExecutionResult.model_validate(
            result.model_dump()
        )

        now = datetime.now(timezone.utc)

        if (
            result.request != request
            or result.status
                is not PostgresWriteExecutionStatus.COMMITTED
            or result.executor != "live:postgres-writer"
            or result.evidence_reference
                != "live:postgres-write:" + request.operation_id
            or not (
                timedelta(0)
                <= now - result.completed_at
                <= timedelta(seconds=30)
            )
        ):
            raise ValueError(
                "Invalid commit receipt"
            )

        def update(connection):
            cursor = connection.execute("""
                UPDATE main.postgres_write_submissions
                SET state = 'COMMIT_RECORDED',
                    result_json = ?,
                    updated_at = ?
                WHERE operation_id = ?
                  AND request_json = ?
                  AND state = 'SUBMISSION_STARTED'
            """, (
                result.model_dump_json(),
                now.isoformat(),
                request.operation_id,
                request.model_dump_json(),
            ))

            if cursor.rowcount != 1:
                raise RuntimeError(
                    "Write submission is not pending"
                )

        self._transaction(update)

    def mark_reconcile_required(self, *, request):
        request = self._request(request)

        def update(connection):
            cursor = connection.execute("""
                UPDATE main.postgres_write_submissions
                SET state = 'RECONCILE_REQUIRED',
                    updated_at = ?
                WHERE operation_id = ?
                  AND request_json = ?
                  AND state IN (
                    'SUBMISSION_STARTED',
                    'COMMIT_RECORDED',
                    'RECONCILE_REQUIRED'
                  )
            """, (
                datetime.now(timezone.utc).isoformat(),
                request.operation_id,
                request.model_dump_json(),
            ))

            if cursor.rowcount != 1:
                raise RuntimeError(
                    "Write submission unavailable"
                )

        self._transaction(update)
