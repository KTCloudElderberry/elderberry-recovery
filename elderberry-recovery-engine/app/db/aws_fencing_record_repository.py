"""Durable AWS fencing records.

This repository stores execution metadata only.
It does not grant dispatch or promotion authority.
"""

import hashlib
import json
import sqlite3

from dataclasses import asdict
from datetime import datetime, timezone
from uuid import UUID

from app.models.primary_fencing import FencingRequest
from app.services.aws_fencing_plan import AWSFencingPlan
from app.services.aws_fencing_receipt import (
    AWSSubmissionReceipt,
)


class AWSRecordError(RuntimeError):
    pass


def canonical(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        default=lambda v: v.isoformat(),
    )


def digest(value):
    return hashlib.sha256(
        value.encode("utf-8")
    ).hexdigest()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


class AWSFencingRecordRepository:

    def __init__(self, connection):
        if type(connection) is not sqlite3.Connection:
            raise AWSRecordError("INVALID_CONNECTION")

        self._connection = connection

    def _require_transaction(self):
        if not self._connection.in_transaction:
            raise AWSRecordError(
                "CALLER_TRANSACTION_REQUIRED"
            )

    def install_schema(self):
        self._require_transaction()

        self._connection.execute("""
            CREATE TABLE IF NOT EXISTS
            main.aws_fencing_records (
                operation_id TEXT PRIMARY KEY,
                event_id TEXT NOT NULL,
                incident_id TEXT NOT NULL,
                request_json TEXT NOT NULL,
                plan_json TEXT NOT NULL,
                plan_sha256 TEXT NOT NULL,
                state TEXT NOT NULL CHECK (
                    state IN (
                        'PREPARED',
                        'RECEIPT_RECORDED',
                        'RECONCILE_REQUIRED'
                    )
                ),
                update_id TEXT UNIQUE,
                receipt_json TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)

    def save_plan(self, *, request, plan):
        self._require_transaction()

        if type(request) is not FencingRequest:
            raise AWSRecordError("INVALID_REQUEST")

        request = FencingRequest.model_validate(
            request.model_dump()
        )

        if type(plan) is not AWSFencingPlan:
            raise AWSRecordError("INVALID_PLAN")

        if (
            request.operation_id != plan.operation_id
            or request.target_id != plan.nodegroup_arn
        ):
            raise AWSRecordError(
                "REQUEST_PLAN_MISMATCH"
            )

        if not (
            request.requested_at
            <= plan.planned_at
            <= datetime.now(timezone.utc)
        ):
            raise AWSRecordError(
                "INVALID_PLAN_CHRONOLOGY"
            )

        request_json = canonical(
            request.model_dump(mode="json")
        )

        plan_json = canonical(asdict(plan))

        now = utc_now()

        try:
            self._connection.execute("""
                INSERT INTO main.aws_fencing_records (
                    operation_id,
                    event_id,
                    incident_id,
                    request_json,
                    plan_json,
                    plan_sha256,
                    state,
                    created_at,
                    updated_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?,
                    'PREPARED', ?, ?
                )
            """, (
                request.operation_id,
                request.event_id,
                request.incident_id,
                request_json,
                plan_json,
                digest(plan_json),
                now,
                now,
            ))

        except sqlite3.IntegrityError:
            raise AWSRecordError(
                "DUPLICATE_OR_INVALID_PLAN"
            ) from None

    def record_receipt(self, *, receipt):
        self._require_transaction()

        if type(receipt) is not AWSSubmissionReceipt:
            raise AWSRecordError("INVALID_RECEIPT")

        request = receipt.result.request

        current = self.load(
            operation_id=request.operation_id
        )

        if current["state"] != "PREPARED":
            raise AWSRecordError(
                "RECEIPT_ALREADY_RECORDED"
            )

        if current["request"] != (
            request.model_dump(mode="json")
        ):
            raise AWSRecordError(
                "RECEIPT_REQUEST_MISMATCH"
            )

        update_id = receipt.update_id

        if update_id is not None:
            try:
                valid_id = (
                    type(update_id) is str
                    and str(UUID(update_id)) == update_id
                )
            except (ValueError, TypeError):
                valid_id = False

            if not valid_id:
                raise AWSRecordError(
                    "INVALID_UPDATE_ID"
                )

            if receipt.evidence_reference != (
                "aws:eks:update:" + update_id
            ):
                raise AWSRecordError(
                    "INVALID_EVIDENCE_REFERENCE"
                )

        elif not receipt.reconcile_required:
            raise AWSRecordError(
                "MISSING_UPDATE_ID"
            )

        if type(receipt.reconcile_required) is not bool:
            raise AWSRecordError(
                "INVALID_RECONCILE_FLAG"
            )

        state = (
            "RECONCILE_REQUIRED"
            if receipt.reconcile_required
            else "RECEIPT_RECORDED"
        )

        payload = canonical({
            "result":
                receipt.result.model_dump(mode="json"),
            "update_id": update_id,
            "evidence_reference":
                receipt.evidence_reference,
            "reconcile_required":
                receipt.reconcile_required,
        })

        try:
            cursor = self._connection.execute("""
                UPDATE main.aws_fencing_records
                SET state = ?,
                    update_id = ?,
                    receipt_json = ?,
                    updated_at = ?
                WHERE operation_id = ?
                  AND state = 'PREPARED'
            """, (
                state,
                update_id,
                payload,
                utc_now(),
                request.operation_id,
            ))

        except sqlite3.IntegrityError:
            raise AWSRecordError(
                "DUPLICATE_OR_INVALID_UPDATE_ID"
            ) from None

        if cursor.rowcount != 1:
            raise AWSRecordError(
                "RECORD_STATE_CHANGED"
            )

    def load(self, *, operation_id):
        cursor = self._connection.execute("""
            SELECT
                operation_id,
                event_id,
                incident_id,
                request_json,
                plan_json,
                plan_sha256,
                state,
                update_id,
                receipt_json,
                created_at,
                updated_at
            FROM main.aws_fencing_records
            WHERE operation_id = ?
        """, (operation_id,))

        row = cursor.fetchone()

        if row is None:
            raise AWSRecordError("RECORD_NOT_FOUND")

        data = dict(zip(
            (column[0] for column in cursor.description),
            row,
        ))

        if digest(data["plan_json"]) != (
            data["plan_sha256"]
        ):
            raise AWSRecordError(
                "PLAN_INTEGRITY_FAILURE"
            )

        data["request"] = json.loads(
            data.pop("request_json")
        )

        data["plan"] = json.loads(
            data.pop("plan_json")
        )

        receipt_json = data.pop("receipt_json")

        data["receipt"] = (
            json.loads(receipt_json)
            if receipt_json is not None
            else None
        )

        data["dispatch_authorized"] = False
        data["retry_authorized"] = False
        data["promotion_authorized"] = False
        data["lock_release_authorized"] = False

        return data
