
"""Durable single-submission guard for AWS fencing.

Isolated development use only.
No AWS transport or mutation authority is provided.
"""

import sqlite3
from pathlib import Path
from datetime import datetime, timezone
from uuid import UUID

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)


class AWSSubmissionGuardError(RuntimeError):
    pass


class AWSSubmissionGuard:

    def __init__(self, *, connection, process_lock):

        if type(connection) is not sqlite3.Connection:
            raise AWSSubmissionGuardError(
                "Invalid database connection"
            )

        if type(process_lock) is not RecoveryProcessLock:
            raise AWSSubmissionGuardError(
                "Invalid process lock"
            )

        rows = connection.execute(
            "PRAGMA database_list"
        ).fetchall()

        paths = [
            row[2] for row in rows
            if row[1] == "main"
        ]

        if len(paths) != 1 or not paths[0]:
            raise AWSSubmissionGuardError(
                "Missing isolated database"
            )

        path = Path(paths[0]).resolve()

        if (
            not path.is_relative_to(Path("/tmp"))
            or not any(
                part.startswith("pytest-")
                for part in path.parts
            )
        ):
            raise AWSSubmissionGuardError(
                "Production database prohibited"
            )

        self._connection = connection
        self._process_lock = process_lock

        self._assert_context()

    def _assert_context(self):

        self._process_lock.assert_owned()

        if self._connection.in_transaction:
            raise AWSSubmissionGuardError(
                "Unexpected active transaction"
            )

        if self._connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise AWSSubmissionGuardError(
                "Foreign keys disabled"
            )

    @staticmethod
    def _validate_id(value):

        if (
            type(value) is not str
            or str(UUID(value)) != value
            or UUID(value).int == 0
        ):
            raise AWSSubmissionGuardError(
                "Invalid operation identity"
            )

    def install_schema(self):

        self._assert_context()

        conn = self._connection

        conn.execute("BEGIN IMMEDIATE")

        try:

            conn.execute("""
                CREATE TABLE IF NOT EXISTS
                main.aws_submission_guards (
                    operation_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL
                        CHECK (
                            state IN (
                                'SUBMISSION_STARTED',
                                'RECEIPT_CONFIRMED',
                                'RECONCILE_REQUIRED'
                            )
                        ),
                    update_id TEXT UNIQUE,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    CHECK (
                        (
                            state = 'RECEIPT_CONFIRMED'
                            AND update_id IS NOT NULL
                        )
                        OR (
                            state != 'RECEIPT_CONFIRMED'
                            AND update_id IS NULL
                        )
                    )
                )
            """)

            self._process_lock.assert_owned()
            conn.commit()

        except BaseException:

            conn.rollback()
            raise

    def begin_submission(self, *, operation_id):

        self._validate_id(operation_id)
        self._assert_context()

        conn = self._connection

        now = datetime.now(
            timezone.utc
        ).isoformat()

        conn.execute("BEGIN IMMEDIATE")

        try:

            conn.execute("""
                INSERT INTO main.aws_submission_guards (
                    operation_id,
                    state,
                    update_id,
                    created_at,
                    updated_at
                )
                VALUES (
                    ?,
                    'SUBMISSION_STARTED',
                    NULL,
                    ?,
                    ?
                )
            """, (operation_id, now, now))

            self._process_lock.assert_owned()
            conn.commit()

        except sqlite3.IntegrityError:

            conn.rollback()

            raise AWSSubmissionGuardError(
                "Submission already started"
            ) from None

        except BaseException:

            conn.rollback()
            raise

    def _finish(
        self,
        *,
        operation_id,
        state,
        update_id,
    ):

        self._validate_id(operation_id)
        self._assert_context()

        conn = self._connection

        now = datetime.now(
            timezone.utc
        ).isoformat()

        conn.execute("BEGIN IMMEDIATE")

        try:

            cursor = conn.execute("""
                UPDATE main.aws_submission_guards
                SET state = ?,
                    update_id = ?,
                    updated_at = ?
                WHERE operation_id = ?
                  AND state = 'SUBMISSION_STARTED'
            """, (
                state,
                update_id,
                now,
                operation_id,
            ))

            if cursor.rowcount != 1:
                raise AWSSubmissionGuardError(
                    "Submission state changed"
                )

            self._process_lock.assert_owned()
            conn.commit()

        except BaseException:

            conn.rollback()
            raise

    def confirm_receipt(
        self,
        *,
        operation_id,
        update_id,
    ):

        self._validate_id(update_id)

        self._finish(
            operation_id=operation_id,
            state="RECEIPT_CONFIRMED",
            update_id=update_id,
        )

    def require_reconciliation(
        self,
        *,
        operation_id,
    ):

        self._finish(
            operation_id=operation_id,
            state="RECONCILE_REQUIRED",
            update_id=None,
        )

    def load(self, *, operation_id):

        self._validate_id(operation_id)
        self._assert_context()

        row = self._connection.execute("""
            SELECT state, update_id
            FROM main.aws_submission_guards
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()

        self._process_lock.assert_owned()

        if row is None:
            return None

        return {
            "state": row[0],
            "update_id": row[1],
            "retry_authorized": False,
            "live_mutation_authorized": False,
        }
