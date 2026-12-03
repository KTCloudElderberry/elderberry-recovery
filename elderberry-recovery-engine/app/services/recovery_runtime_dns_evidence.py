"""Restore DNS execution evidence without dispatch authority."""

import json
import sqlite3

from dataclasses import dataclass
from datetime import datetime, timezone

from app.models.cloudflare_dns import (
    CloudflareDNSRequest,
    CloudflareDNSExecutionResult,
    CloudflareDNSExecutionStatus,
)

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    STAGE_ORDER,
    SUCCESS_OUTCOMES,
)

from app.services.recovery_runtime_context import (
    restore_runtime_context,
)


@dataclass(frozen=True)
class RuntimeDNSEvidenceProvider:
    connection: sqlite3.Connection
    process_lock: object

    def _assert_idle(self):
        self.process_lock.assert_owned()

        if type(self.connection) is not sqlite3.Connection:
            raise TypeError("Invalid DNS evidence connection")

        if self.connection.in_transaction:
            raise RuntimeError("Active evidence transaction")

        if self.connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

    def _read(self, operation_id):
        self._assert_idle()

        row = self.connection.execute("""
            SELECT event_id, incident_id, request_json,
                   started_at, state, receipt_json
            FROM main.cloudflare_live_submissions
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()

        if row is None:
            raise PermissionError(
                "Durable DNS receipt missing"
            )

        return tuple(row)

    def __call__(self, *, operation, submitted):
        self._assert_idle()

        if (
            type(submitted) is not JournalEntry
            or submitted.operation != operation
            or operation.stage is not STAGE_ORDER[3]
            or submitted.status
                is not JournalStatus.RESULT_RECORDED
            or submitted.revision != 2
            or submitted.outcome
                is not SUCCESS_OUTCOMES[STAGE_ORDER[3]]
            or submitted.executor != "live:cloudflare-dns"
        ):
            raise PermissionError(
                "Invalid DNS evidence context"
            )

        restored = restore_runtime_context(
            connection=self.connection,
            process_lock=self.process_lock,
            entry=submitted,
        )

        request = restored.request

        if type(request) is not CloudflareDNSRequest:
            raise TypeError("Invalid restored DNS request")

        row = self._read(operation.operation_id)

        result = self._restore_receipt(
            request=request,
            submitted=submitted,
            row=row,
        )

        confirmed = restore_runtime_context(
            connection=self.connection,
            process_lock=self.process_lock,
            entry=submitted,
        )

        if (
            confirmed.request != request
            or confirmed.entry != submitted
            or self._read(operation.operation_id) != row
        ):
            raise RuntimeError(
                "Durable DNS evidence changed"
            )

        self._assert_idle()

        return result

    @staticmethod
    def _restore_receipt(*, request, submitted, row):
        (
            event_id,
            incident_id,
            request_json,
            started_at,
            state,
            receipt_json,
        ) = row

        if (
            event_id != request.event_id
            or incident_id != request.incident_id
            or request_json != request.model_dump_json()
            or state != "RECEIPT_RECORDED"
            or type(receipt_json) is not str
        ):
            raise PermissionError(
                "Durable DNS receipt context mismatch"
            )

        def strict_object(pairs):
            result = {}

            for key, value in pairs:
                if key in result:
                    raise ValueError(
                        "Duplicate DNS receipt field"
                    )

                result[key] = value

            return result

        receipt = json.loads(
            receipt_json,
            object_pairs_hook=strict_object,
        )

        if (
            type(receipt) is not dict
            or set(receipt) != {
                "completed_at",
                "operation_id",
                "observed_record",
                "api_success_confirmed",
                "update_confirmed",
                "independent_verification_required",
            }
            or receipt["operation_id"]
                != request.operation_id
            or receipt["api_success_confirmed"] is not True
            or receipt["update_confirmed"] is not True
            or receipt[
                "independent_verification_required"
            ] is not True
            or receipt["observed_record"]
                != request.desired_record.model_dump(
                    mode="json"
                )
        ):
            raise PermissionError(
                "Invalid durable DNS receipt"
            )

        started = datetime.fromisoformat(started_at)

        completed = datetime.fromisoformat(
            receipt["completed_at"]
        )

        reference = (
            "live:cloudflare:receipt:"
            + request.operation_id
        )

        if (
            started.utcoffset() is None
            or completed.utcoffset() is None
            or not (
                request.requested_at
                <= started
                <= completed
                <= submitted.recorded_at
                <= datetime.now(timezone.utc)
            )
            or completed != submitted.execution_completed_at
            or reference
                != submitted.execution_evidence_reference
        ):
            raise PermissionError(
                "DNS receipt journal mismatch"
            )

        return CloudflareDNSExecutionResult(
            request=request,
            status=CloudflareDNSExecutionStatus.UPDATED,
            executor="live:cloudflare-dns",
            completed_at=completed,
            reason="DNS_UPDATE_ACCEPTED_NOT_VERIFIED",
            observed_record=request.desired_record,
            api_success_confirmed=True,
            update_confirmed=True,
            evidence_reference=reference,
        )
