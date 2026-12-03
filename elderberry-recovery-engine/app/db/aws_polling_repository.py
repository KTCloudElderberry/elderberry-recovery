"""Durable AWS polling outcomes.

Polling outcomes are observations, not execution authority.
"""

from dataclasses import asdict
from datetime import datetime, timezone
from uuid import UUID
import hashlib
import json
import sqlite3

from app.services.aws_fencing_polling import (
    AWSFencingPollingDecision,
)


class AWSPollingRecordError(RuntimeError):
    pass


class AWSPollingRepository:

    def __init__(self, connection):

        if type(connection) is not sqlite3.Connection:
            raise AWSPollingRecordError(
                "Invalid connection"
            )

        self._connection = connection

    def _require_transaction(self):

        if not self._connection.in_transaction:
            raise AWSPollingRecordError(
                "Explicit transaction required"
            )

    def install_schema(self):

        self._require_transaction()

        self._connection.execute("""
            CREATE TABLE IF NOT EXISTS
            main.aws_fencing_polling_outcomes (
                operation_id TEXT PRIMARY KEY,
                update_id TEXT NOT NULL UNIQUE,
                outcome_json TEXT NOT NULL,
                outcome_sha256 TEXT NOT NULL,
                recorded_at TEXT NOT NULL,
                FOREIGN KEY(operation_id)
                    REFERENCES aws_fencing_records(
                        operation_id
                    )
            )
        """)

    def save(self, *, operation_id, decision):

        self._require_transaction()

        if type(decision) is not AWSFencingPollingDecision:
            raise AWSPollingRecordError(
                "Invalid polling decision"
            )

        if (
            type(operation_id) is not str
            or not operation_id
            or len(operation_id) > 128
        ):
            raise AWSPollingRecordError(
                "Invalid operation identity"
            )

        try:
            valid_id = (
                type(decision.update_id) is str
                and str(UUID(decision.update_id))
                    == decision.update_id
                and UUID(decision.update_id).int != 0
            )
        except (ValueError, TypeError):
            valid_id = False

        if not valid_id:
            raise AWSPollingRecordError(
                "Invalid update identity"
            )

        if (
            type(decision.reconcile_required) is not bool
            or type(decision.verification_candidate) is not bool
            or decision.reconcile_required
                == decision.verification_candidate
            or type(decision.attempts) is not int
            or not 0 <= decision.attempts <= 60
            or type(decision.reason) is not str
            or not decision.reason
            or len(decision.reason) > 256
        ):
            raise AWSPollingRecordError(
                "Invalid polling outcome"
            )

        if decision.verification_candidate and (
            decision.update_status != "Successful"
            or decision.attempts < 1
        ):
            raise AWSPollingRecordError(
                "Invalid success observation"
            )

        row = self._connection.execute("""
            SELECT update_id, state
            FROM main.aws_fencing_records
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()

        if (
            row is None
            or row[0] != decision.update_id
            or row[1] != "RECEIPT_RECORDED"
        ):
            raise AWSPollingRecordError(
                "AWS receipt context mismatch"
            )

        payload = json.dumps(
            asdict(decision),
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )

        digest = hashlib.sha256(
            payload.encode()
        ).hexdigest()

        existing = self.load(
            operation_id=operation_id
        )

        if existing is not None:

            if existing != decision:
                raise AWSPollingRecordError(
                    "Conflicting polling outcome"
                )

            return

        self._connection.execute("""
            INSERT INTO
                main.aws_fencing_polling_outcomes
            (
                operation_id,
                update_id,
                outcome_json,
                outcome_sha256,
                recorded_at
            )
            VALUES (?, ?, ?, ?, ?)
        """, (
            operation_id,
            decision.update_id,
            payload,
            digest,
            datetime.now(timezone.utc).isoformat(),
        ))

    def load(self, *, operation_id):

        row = self._connection.execute("""
            SELECT update_id,
                   outcome_json,
                   outcome_sha256
            FROM main.aws_fencing_polling_outcomes
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()

        if row is None:
            return None

        if hashlib.sha256(
            row[1].encode()
        ).hexdigest() != row[2]:
            raise AWSPollingRecordError(
                "Polling record integrity mismatch"
            )

        decision = AWSFencingPollingDecision(
            **json.loads(row[1])
        )

        if decision.update_id != row[0]:
            raise AWSPollingRecordError(
                "Polling update identity mismatch"
            )

        return decision
