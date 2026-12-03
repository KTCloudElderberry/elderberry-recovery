"""Recovery execution journal service.

This module records execution metadata only.
It does not authorize or dispatch infrastructure operations.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)
from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalOperation,
    JournalStatus,
    RecoveryExecutionStage,
)
from app.models.primary_fencing import FencingRequest
from app.models.cnpg_promotion import CNPGPromotionRequest
from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)
from app.models.cloudflare_dns import CloudflareDNSRequest
from app.models.external_service_verification import (
    ExternalServiceVerificationRequest,
)


StageRequest = (
    FencingRequest
    | CNPGPromotionRequest
    | PostgresWriteRequest
    | CloudflareDNSRequest
    | ExternalServiceVerificationRequest
)

REQUEST_HASH_VERSION = 1

MAX_REQUEST_BYTES = 65536


class JournalServiceError(RuntimeError):
    """Base journal service error."""


class JournalRequestError(JournalServiceError):
    """Invalid or inconsistent stage request."""


def _validate_request(
    request: StageRequest,
) -> StageRequest:
    """Revalidate exact supported request model types."""

    request_type = type(request)

    if request_type not in (
        FencingRequest,
        CNPGPromotionRequest,
        PostgresWriteRequest,
        CloudflareDNSRequest,
        ExternalServiceVerificationRequest,
    ):
        raise JournalRequestError(
            "Unsupported stage request type"
        )

    try:
        return request_type.model_validate(
            request.model_dump(mode="python")
        )

    except (TypeError, ValueError) as exc:
        raise JournalRequestError(
            "Invalid stage request"
        ) from exc


def _stage_and_predecessors(
    request: StageRequest,
) -> tuple[RecoveryExecutionStage, tuple[str, ...]]:
    """Derive stage and predecessor identities from the request."""

    request_type = type(request)

    if request_type is FencingRequest:
        return (
            RecoveryExecutionStage.PRIMARY_FENCING,
            (),
        )

    if request_type is CNPGPromotionRequest:
        return (
            RecoveryExecutionStage.CNPG_PROMOTION,
            (
                request.fencing_operation_id,
            ),
        )

    if request_type is PostgresWriteRequest:
        return (
            RecoveryExecutionStage.POSTGRES_WRITE,
            (
                request.fencing_operation_id,
                request.promotion_operation_id,
            ),
        )

    if request_type is CloudflareDNSRequest:
        return (
            RecoveryExecutionStage.CLOUDFLARE_DNS,
            (
                request.fencing_operation_id,
                request.promotion_operation_id,
                request.write_operation_id,
            ),
        )

    if request_type is ExternalServiceVerificationRequest:
        return (
            RecoveryExecutionStage.EXTERNAL_SERVICE,
            (
                request.fencing_operation_id,
                request.promotion_operation_id,
                request.write_operation_id,
                request.dns_operation_id,
            ),
        )

    raise JournalRequestError(
        "Unsupported stage request type"
    )


def _request_digest(
    request: StageRequest,
) -> str:
    """Hash a validated, versioned stage request representation."""

    stage, _ = _stage_and_predecessors(request)

    try:
        payload = request.model_dump(
            mode="json",
            by_alias=False,
            exclude_none=False,
            exclude_defaults=False,
            exclude_unset=False,
        )

        payload["requested_at"] = (
            request.requested_at
            .astimezone(timezone.utc)
            .isoformat(timespec="microseconds")
        )

        document = {
            "hash_version": REQUEST_HASH_VERSION,
            "stage": stage.value,
            "request": payload,
        }

        encoded = json.dumps(
            document,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")

    except (TypeError, ValueError, OverflowError) as exc:
        raise JournalRequestError(
            "Request serialization failed"
        ) from exc

    if not 0 < len(encoded) <= MAX_REQUEST_BYTES:
        raise JournalRequestError(
            "Request representation exceeds size limit"
        )

    return hashlib.sha256(encoded).hexdigest()


def calculate_request_sha256(
    request: StageRequest,
) -> str:
    """Return the digest of a revalidated stage request."""

    validated = _validate_request(request)

    return _request_digest(validated)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)



def restore_journal_request(*, operation, request_json):
    """Restore an exact request without granting execution authority."""

    if type(operation) is not JournalOperation:
        raise JournalRequestError(
            "Invalid stored operation"
        )

    if type(request_json) is not str:
        raise JournalRequestError(
            "Invalid stored request representation"
        )

    if not 0 < len(request_json.encode("utf-8")) <= MAX_REQUEST_BYTES:
        raise JournalRequestError(
            "Stored request exceeds size limit"
        )

    models = {
        RecoveryExecutionStage.PRIMARY_FENCING:
            FencingRequest,
        RecoveryExecutionStage.CNPG_PROMOTION:
            CNPGPromotionRequest,
        RecoveryExecutionStage.POSTGRES_WRITE:
            PostgresWriteRequest,
        RecoveryExecutionStage.CLOUDFLARE_DNS:
            CloudflareDNSRequest,
        RecoveryExecutionStage.EXTERNAL_SERVICE:
            ExternalServiceVerificationRequest,
    }

    def unique_object(pairs):
        result = {}

        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key")

            result[key] = value

        return result

    try:
        request_type = models[operation.stage]

        payload = json.loads(
            request_json,
            object_pairs_hook=unique_object,
        )

        if type(payload) is not dict:
            raise ValueError("Request object required")

        if set(payload) != set(request_type.model_fields):
            raise ValueError("Request fields mismatch")

        request = _validate_request(
            request_type.model_validate_json(request_json)
        )

        rebuilt = build_journal_operation(
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
        )

    except (KeyError, TypeError, ValueError) as exc:
        raise JournalRequestError(
            "Stored request validation failed"
        ) from exc

    if rebuilt != operation:
        raise JournalRequestError(
            "Stored request identity mismatch"
        )

    return request


def build_journal_operation(
    *,
    request: StageRequest,
    attempt_id: str,
    lock_acquired_at: datetime,
) -> JournalOperation:
    """Construct operation metadata without persisting or executing."""

    validated = _validate_request(request)

    stage, predecessors = _stage_and_predecessors(
        validated
    )

    if (
        not isinstance(lock_acquired_at, datetime)
        or lock_acquired_at.tzinfo is None
        or lock_acquired_at.utcoffset() is None
    ):
        raise JournalRequestError(
            "Timezone-aware lock timestamp is required"
        )

    now = _utc_now()

    if lock_acquired_at > now:
        raise JournalRequestError(
            "Lock timestamp is in the future"
        )

    if validated.requested_at > now:
        raise JournalRequestError(
            "Request timestamp is in the future"
        )

    try:
        return JournalOperation(
            event_id=validated.event_id,
            incident_id=validated.incident_id,
            attempt_id=attempt_id,
            operation_id=validated.operation_id,
            stage=stage,
            predecessor_operation_ids=predecessors,
            request_sha256=_request_digest(validated),
            lock_acquired_at=lock_acquired_at.astimezone(
                timezone.utc
            ),
            requested_at=validated.requested_at.astimezone(
                timezone.utc
            ),
        )

    except (TypeError, ValueError) as exc:
        raise JournalRequestError(
            "Invalid journal operation metadata"
        ) from exc


class RecoveryExecutionJournalService:
    """Persist journal metadata through an injected repository.

    No connection is opened or closed by this service.
    Persistence errors propagate to the caller.
    No automatic retries or infrastructure dispatch are performed.
    """

    def __init__(
        self,
        *,
        repository: RecoveryExecutionJournalRepository,
    ):
        if not isinstance(
            repository,
            RecoveryExecutionJournalRepository,
        ):
            raise TypeError(
                "Journal repository is required"
            )

        self._repository = repository


    def restore_request(self, *, operation_id):
        operation, request_json = (
            self._repository.load_durable_request(
                operation_id=operation_id,
            )
        )

        return restore_journal_request(
            operation=operation,
            request_json=request_json,
        )

    def record_intent(
        self,
        *,
        request: StageRequest,
        attempt_id: str,
        lock_acquired_at: datetime,
    ) -> JournalEntry:
        """Persist the initial intent before any external dispatch."""

        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
        )

        entry = JournalEntry(
            operation=operation,
            status=JournalStatus.INTENT_RECORDED,
            revision=0,
            recorded_at=_utc_now(),
            reason="Execution intent recorded; no dispatch authorized",
        )

        validated = _validate_request(request)

        request_json = validated.model_dump_json()

        restored = restore_journal_request(
            operation=operation,
            request_json=request_json,
        )

        if _request_digest(restored) != operation.request_sha256:
            raise JournalRequestError(
                "Request persistence identity mismatch"
            )

        return self._repository.record_intent(
            entry,
            request_json=request_json,
        )

    def record_dispatching(
        self,
        *,
        request: StageRequest,
        attempt_id: str,
        lock_acquired_at: datetime,
    ) -> JournalEntry:
        """Persist pre-dispatch metadata without execution authority.

        A successful return confirms journal persistence only.
        The caller must independently enforce execution safety gates.
        """

        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
        )

        previous = self._repository.get_latest(
            operation.operation_id
        )

        if previous is None:
            raise JournalServiceError(
                "Execution intent does not exist"
            )

        if previous.operation != operation:
            raise JournalRequestError(
                "Dispatch request differs from recorded intent"
            )

        if (
            previous.status
            is not JournalStatus.INTENT_RECORDED
            or previous.revision != 0
        ):
            raise JournalServiceError(
                "Operation is not eligible for dispatch recording"
            )

        now = _utc_now()

        if now < previous.recorded_at:
            raise JournalServiceError(
                "Journal clock moved backwards"
            )

        entry = JournalEntry(
            operation=previous.operation,
            status=JournalStatus.DISPATCHING,
            revision=1,
            recorded_at=now,
            reason=(
                "Pre-dispatch metadata recorded; "
                "no execution authority granted"
            ),
        )

        return self._repository.append_entry(
            entry,
            expected_revision=previous.revision,
        )

    def record_result(
        self,
        *,
        request: StageRequest,
        attempt_id: str,
        lock_acquired_at: datetime,
        result: object,
        expected_executor: str,
        execution_evidence_reference: str | None = None,
        probe_id: str | None = None,
    ) -> JournalEntry:
        """Persist validated execution metadata without granting authority.

        Expected identities and external evidence references must originate
        from trusted internal configuration and execution adapters.

        Invalid or unavailable results require separate reconciliation.
        No infrastructure requests or automatic retries are performed.
        """
        from app.models.recovery_execution_journal import (
            JournalExecutionOutcome,
            RecoveryExecutionStage,
            SUCCESS_OUTCOMES,
        )
        from app.models.primary_fencing import (
            FencingExecutionResult,
            FencingExecutionStatus,
        )
        from app.models.cnpg_promotion import (
            CNPGPromotionExecutionResult,
            CNPGPromotionExecutionStatus,
        )
        from app.models.postgres_write_verification import (
            PostgresWriteExecutionResult,
            PostgresWriteExecutionStatus,
        )
        from app.models.cloudflare_dns import (
            CloudflareDNSExecutionResult,
            CloudflareDNSExecutionStatus,
        )
        from app.models.external_service_verification import (
            ExternalServiceProbeResult,
        )
        from app.services.primary_fencing_executor import (
            validate_fencing_execution_result,
        )
        from app.services.cnpg_promotion_executor import (
            validate_cnpg_promotion_execution_result,
        )
        from app.services.postgres_write_executor import (
            validate_postgres_write_execution_result,
        )
        from app.services.cloudflare_dns_executor import (
            validate_cloudflare_dns_execution_result,
        )
        from app.services.external_service_probe import (
            validate_external_service_probe_result,
        )

        def validate_text(value, limit):
            if (
                type(value) is not str
                or not 1 <= len(value) <= limit
                or value != value.strip()
                or any(
                    ord(char) < 32 or ord(char) == 127
                    for char in value
                )
            ):
                raise JournalRequestError(
                    "Invalid execution metadata identifier"
                )

            return value

        expected_executor = validate_text(
            expected_executor,
            128,
        )

        if expected_executor.startswith("internal:"):
            raise JournalRequestError(
                "Internal fallback is not an execution provider"
            )

        if execution_evidence_reference is not None:
            validate_text(
                execution_evidence_reference,
                512,
            )

        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
        )

        previous = self._repository.get_latest(
            operation.operation_id
        )

        if previous is None:
            raise JournalServiceError(
                "Execution intent does not exist"
            )

        if previous.operation != operation:
            raise JournalRequestError(
                "Result request differs from recorded intent"
            )

        if (
            previous.status is not JournalStatus.DISPATCHING
            or previous.revision != 1
        ):
            raise JournalServiceError(
                "Operation is not eligible for result recording"
            )

        stage = operation.stage

        contracts = {
            RecoveryExecutionStage.PRIMARY_FENCING: (
                FencingExecutionResult,
                FencingExecutionStatus,
                validate_fencing_execution_result,
            ),
            RecoveryExecutionStage.CNPG_PROMOTION: (
                CNPGPromotionExecutionResult,
                CNPGPromotionExecutionStatus,
                validate_cnpg_promotion_execution_result,
            ),
            RecoveryExecutionStage.POSTGRES_WRITE: (
                PostgresWriteExecutionResult,
                PostgresWriteExecutionStatus,
                validate_postgres_write_execution_result,
            ),
            RecoveryExecutionStage.CLOUDFLARE_DNS: (
                CloudflareDNSExecutionResult,
                CloudflareDNSExecutionStatus,
                validate_cloudflare_dns_execution_result,
            ),
        }

        if stage is RecoveryExecutionStage.EXTERNAL_SERVICE:
            raise JournalServiceError(
                "Use aggregate external service verification"
            )

        else:
            if probe_id is not None:
                raise JournalRequestError(
                    "Probe identity is only valid for external service"
                )

            result_type, status_type, validator = contracts[stage]

            if type(result) is not result_type:
                raise JournalRequestError(
                    "Execution result does not match recovery stage"
                )

            if type(result.status) is not status_type:
                raise JournalRequestError(
                    "Invalid execution result status"
                )

            if result.executor != expected_executor:
                raise JournalRequestError(
                    "Execution provider identity mismatch"
                )

            result_operation = build_journal_operation(
                request=result.request,
                attempt_id=attempt_id,
                lock_acquired_at=lock_acquired_at,
            )

            if result_operation != operation:
                raise JournalRequestError(
                    "Execution result request differs from recorded intent"
                )

            validated = validator(
                request=request,
                result=result,
                expected_executor=expected_executor,
            )

            if (
                validated.executor != expected_executor
                or validated.model_dump() != result.model_dump()
            ):
                raise JournalServiceError(
                    "Execution result requires reconciliation"
                )

            executor = validated.executor
            completed_at = validated.completed_at

            reference = getattr(
                validated,
                "evidence_reference",
                None,
            )

            outcome = JournalExecutionOutcome(
                validated.status.value
            )

        if stage in {
            RecoveryExecutionStage.PRIMARY_FENCING,
            RecoveryExecutionStage.CNPG_PROMOTION,
        }:
            reference = execution_evidence_reference

        elif (
            execution_evidence_reference is not None
            and execution_evidence_reference != reference
        ):
            raise JournalRequestError(
                "Execution evidence reference mismatch"
            )

        if reference is not None:
            validate_text(reference, 512)

        if (
            outcome is SUCCESS_OUTCOMES[stage]
            and reference is None
        ):
            raise JournalRequestError(
                "Successful execution requires evidence reference"
            )

        now = _utc_now()

        if not (
            previous.recorded_at
            <= completed_at
            <= now
        ):
            raise JournalServiceError(
                "Execution result timestamp is inconsistent"
            )

        entry = JournalEntry(
            operation=previous.operation,
            status=JournalStatus.RESULT_RECORDED,
            revision=previous.revision + 1,
            recorded_at=now,
            outcome=outcome,
            executor=executor,
            execution_completed_at=completed_at,
            execution_evidence_reference=reference,
            reason=(
                "Execution result metadata recorded: "
                + outcome.value
                + "; independent verification required"
            ),
        )

        return self._repository.append_entry(
            entry,
            expected_revision=previous.revision,
        )


    def repair_aws_durable_receipt(
        self,
        *,
        connection,
        process_lock,
        operation_id: str,
    ) -> JournalEntry:
        """Restore historical AWS receipt metadata only."""

        import sqlite3
        import os
        from pathlib import Path
        from datetime import datetime, timezone
        from uuid import UUID

        from app.core.recovery_process_lock import (
            RecoveryProcessLock,
        )
        from app.db.aws_submission_guard import (
            AWSSubmissionGuard,
        )
        from app.db.aws_fencing_record_repository import (
            AWSFencingRecordRepository,
        )
        from app.db.recovery_execution_journal_repository import (
            RecoveryExecutionJournalRepository,
        )
        from app.models.primary_fencing import (
            FencingRequest,
            FencingExecutionResult,
            FencingExecutionStatus,
        )
        from app.models.recovery_execution_journal import (
            JournalEntry,
            JournalStatus,
            JournalExecutionOutcome,
            RecoveryExecutionStage,
        )
        from app.services.aws_submission_recovery import (
            assess_submission_recovery,
        )
        from app.services.primary_fencing_executor import (
            MAX_REQUEST_AGE,
        )

        if (
            os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true"
        ):
            raise JournalServiceError(
                "Automatic recovery is disabled"
            )

        if not isinstance(connection, sqlite3.Connection):
            raise JournalServiceError(
                "Invalid recovery database connection"
            )

        if not isinstance(process_lock, RecoveryProcessLock):
            raise JournalServiceError(
                "Invalid recovery process lock"
            )

        process_lock.assert_owned()

        if connection.in_transaction:
            raise JournalServiceError(
                "Unexpected recovery database transaction"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise JournalServiceError(
                "Foreign key protection is required"
            )

        database_path = Path(
            connection.execute(
                "PRAGMA database_list"
            ).fetchone()[2]
        ).resolve()

        if (
            not database_path.is_relative_to(Path("/tmp"))
            or not any(
                part.startswith("pytest-")
                for part in database_path.parts
            )
        ):
            raise JournalServiceError(
                "Durable receipt repair requires isolated database"
            )

        repository = RecoveryExecutionJournalRepository(
            connection=connection
        )

        previous = repository.get_latest(operation_id)

        if (
            previous is None
            or previous.status is not JournalStatus.DISPATCHING
            or previous.revision != 1
            or previous.operation.stage
                is not RecoveryExecutionStage.PRIMARY_FENCING
        ):
            raise JournalServiceError(
                "AWS journal repair is not eligible"
            )

        operation = previous.operation

        def assert_active_context():
            process_lock.assert_owned()

            row = connection.execute("""
                SELECT e.incident_id,
                       e.incident_status,
                       e.failure_type,
                       e.status,
                       l.acquired_at
                FROM main.recovery_events AS e
                JOIN main.recovery_execution_locks AS l
                  ON l.event_id = e.event_id
                WHERE e.event_id = ?
                  AND l.lock_name = 'GLOBAL_RECOVERY'
            """, (operation.event_id,)).fetchone()

            if (
                row is None
                or tuple(row[:4]) != (
                    operation.incident_id,
                    "OPEN",
                    "SITE_OUTAGE",
                    "VALIDATING",
                )
                or datetime.fromisoformat(row[4])
                    != operation.lock_acquired_at
            ):
                raise JournalServiceError(
                    "AWS receipt repair ownership mismatch"
                )

        assert_active_context()

        history = repository.get_history(operation_id)

        if (
            len(history) != 2
            or history[0].status
                is not JournalStatus.INTENT_RECORDED
            or history[0].revision != 0
            or history[0].operation != operation
            or history[1] != previous
        ):
            raise JournalServiceError(
                "Invalid interrupted journal history"
            )

        guard = AWSSubmissionGuard(
            connection=connection,
            process_lock=process_lock,
        )

        guard_record = guard.load(
            operation_id=operation_id
        )

        aws_record = AWSFencingRecordRepository(
            connection
        ).load(
            operation_id=operation_id
        )

        decision = assess_submission_recovery(
            operation_id=operation_id,
            guard_record=guard_record,
            aws_record=aws_record,
        )

        if (
            not decision.journal_review_required
            or decision.update_id is None
        ):
            raise JournalServiceError(
                "Durable AWS receipt requires reconciliation"
            )

        request = FencingRequest.model_validate(
            aws_record["request"]
        )

        receipt = aws_record["receipt"]

        result = FencingExecutionResult.model_validate(
            receipt["result"]
        )

        expected_operation = build_journal_operation(
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
        )

        if expected_operation != operation:
            raise JournalServiceError(
                "AWS receipt operation mismatch"
            )

        if (
            result.request != request
            or result.status
                is not FencingExecutionStatus.REQUESTED
            or result.executor != "aws:eks-fencing"
            or result.reason
                != "AWS_UPDATE_ACCEPTED_NOT_VERIFIED"
        ):
            raise JournalServiceError(
                "Invalid persisted AWS execution result"
            )

        update_id = decision.update_id

        if (
            not isinstance(update_id, str)
            or str(UUID(update_id)) != update_id
        ):
            raise JournalServiceError(
                "Invalid AWS update identity"
            )

        reference = "aws:eks:update:" + update_id

        if (
            receipt["update_id"] != update_id
            or receipt["evidence_reference"] != reference
            or receipt["reconcile_required"] is not False
            or len(reference) > 512
            or not reference.isascii()
            or reference != reference.strip()
        ):
            raise JournalServiceError(
                "AWS receipt evidence mismatch"
            )

        now = datetime.now(timezone.utc)

        if not (
            request.requested_at
            <= history[0].recorded_at
            <= previous.recorded_at
            <= result.completed_at
            <= now
        ):
            raise JournalServiceError(
                "Invalid historical AWS receipt timestamps"
            )

        if (
            result.completed_at - request.requested_at
            > MAX_REQUEST_AGE
        ):
            raise JournalServiceError(
                "AWS result was stale at original execution"
            )

        assert_active_context()

        entry = JournalEntry(
            operation=operation,
            status=JournalStatus.RESULT_RECORDED,
            revision=2,
            recorded_at=now,
            outcome=JournalExecutionOutcome.REQUESTED,
            executor=result.executor,
            execution_completed_at=result.completed_at,
            execution_evidence_reference=reference,
            reason=(
                "Execution result metadata recorded: "
                "REQUESTED; independent verification required"
            ),
        )

        persisted = repository.append_entry(
            entry,
            expected_revision=1,
        )

        assert_active_context()

        if repository.get_latest(operation_id) != persisted:
            raise JournalServiceError(
                "AWS repaired journal readback mismatch"
            )

        return persisted

    def record_verification(
        self,
        *,
        request: StageRequest,
        attempt_id: str,
        lock_acquired_at: datetime,
        execution: object,
        observation: object,
        verifier: object,
        expected_verifier: str,
        execution_evidence_reference: str | None = None,
        stage_evidence_repository=None,
    ) -> JournalEntry:
        """Record independent verification metadata only.

        The verifier instance and expected identities must originate
        from trusted internal configuration.

        External service aggregate evidence requires a separate
        journal contract and is deliberately unsupported here.

        No execution, retry, rollback, finalization, or lock release
        authority is granted by this method.
        """
        from datetime import timedelta

        from app.models.recovery_execution_journal import (
            SUCCESS_OUTCOMES,
        )
        from app.models.primary_fencing import (
            FencingExecutionResult,
            FencingVerificationResult,
            FencingVerificationStatus,
        )
        from app.models.cnpg_promotion import (
            CNPGPromotionExecutionResult,
            CNPGPromotionVerificationResult,
            CNPGPromotionVerificationStatus,
        )
        from app.models.postgres_write_verification import (
            PostgresWriteExecutionResult,
            PostgresWriteVerificationResult,
            PostgresWriteVerificationStatus,
        )
        from app.models.cloudflare_dns import (
            CloudflareDNSExecutionResult,
            CloudflareDNSVerificationResult,
            CloudflareDNSVerificationStatus,
        )
        from app.services.primary_fencing_verifier import (
            PrimaryFencingVerifier,
        )
        from app.services.cnpg_promotion_verifier import (
            CNPGPromotionVerifier,
        )
        from app.services.postgres_write_verifier import (
            PostgresWriteVerifier,
        )
        from app.services.cloudflare_dns_verifier import (
            CloudflareDNSVerifier,
        )

        def validate_text(value, limit):
            if (
                type(value) is not str
                or not 1 <= len(value) <= limit
                or value != value.strip()
                or any(
                    ord(char) < 32 or ord(char) == 127
                    for char in value
                )
            ):
                raise JournalRequestError(
                    "Invalid verification metadata identifier"
                )

            return value

        expected_verifier = validate_text(
            expected_verifier,
            128,
        )

        if expected_verifier.startswith("internal:"):
            raise JournalRequestError(
                "Internal fallback is not independent evidence"
            )

        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
        )

        stage = operation.stage

        if stage is RecoveryExecutionStage.EXTERNAL_SERVICE:
            raise JournalServiceError(
                "External service aggregate journal contract "
                "is not yet implemented"
            )

        previous = self._repository.get_latest(
            operation.operation_id
        )

        if previous is None:
            raise JournalServiceError(
                "Recorded execution result does not exist"
            )

        if previous.operation != operation:
            raise JournalRequestError(
                "Verification request differs from recorded intent"
            )

        if (
            previous.status is not JournalStatus.RESULT_RECORDED
            or previous.revision != 2
        ):
            raise JournalServiceError(
                "Operation is not eligible for verification recording"
            )

        if previous.outcome is not SUCCESS_OUTCOMES[stage]:
            raise JournalServiceError(
                "Recorded execution outcome is not successful"
            )

        if (
            previous.executor is None
            or previous.executor.startswith("internal:")
            or previous.executor == expected_verifier
        ):
            raise JournalServiceError(
                "Independent verifier identity is required"
            )

        contracts = {
            RecoveryExecutionStage.PRIMARY_FENCING: (
                FencingExecutionResult,
                FencingVerificationResult,
                FencingVerificationStatus,
                PrimaryFencingVerifier,
            ),
            RecoveryExecutionStage.CNPG_PROMOTION: (
                CNPGPromotionExecutionResult,
                CNPGPromotionVerificationResult,
                CNPGPromotionVerificationStatus,
                CNPGPromotionVerifier,
            ),
            RecoveryExecutionStage.POSTGRES_WRITE: (
                PostgresWriteExecutionResult,
                PostgresWriteVerificationResult,
                PostgresWriteVerificationStatus,
                PostgresWriteVerifier,
            ),
            RecoveryExecutionStage.CLOUDFLARE_DNS: (
                CloudflareDNSExecutionResult,
                CloudflareDNSVerificationResult,
                CloudflareDNSVerificationStatus,
                CloudflareDNSVerifier,
            ),
        }

        (
            execution_type,
            observation_type,
            status_type,
            verifier_type,
        ) = contracts[stage]

        if type(execution) is not execution_type:
            raise JournalRequestError(
                "Execution result does not match recovery stage"
            )

        if type(observation) is not observation_type:
            raise JournalRequestError(
                "Observation does not match recovery stage"
            )

        if type(verifier) is not verifier_type:
            raise JournalRequestError(
                "Verifier does not match recovery stage"
            )

        for supplied_request in (
            execution.request,
            observation.request,
        ):
            supplied_operation = build_journal_operation(
                request=supplied_request,
                attempt_id=attempt_id,
                lock_acquired_at=lock_acquired_at,
            )

            if supplied_operation != operation:
                raise JournalRequestError(
                    "Verification evidence request mismatch"
                )

        if (
            execution.executor != previous.executor
            or execution.completed_at
            != previous.execution_completed_at
            or execution.status.value
            != previous.outcome.value
        ):
            raise JournalRequestError(
                "Execution metadata differs from recorded result"
            )

        if stage in {
            RecoveryExecutionStage.PRIMARY_FENCING,
            RecoveryExecutionStage.CNPG_PROMOTION,
        }:
            reference = execution_evidence_reference
        else:
            reference = execution.evidence_reference

            if (
                execution_evidence_reference is not None
                and execution_evidence_reference != reference
            ):
                raise JournalRequestError(
                    "Execution evidence reference mismatch"
                )

        validate_text(reference, 512)

        if reference != previous.execution_evidence_reference:
            raise JournalRequestError(
                "Execution evidence differs from recorded result"
            )

        if (
            type(observation.status) is not status_type
            or observation.status is not status_type.VERIFIED
            or observation.verifier != expected_verifier
        ):
            raise JournalServiceError(
                "Successful independent observation is required"
            )

        verified = verifier.verify(
            request=request,
            execution=execution,
            observation=observation,
        )

        if (
            type(verified) is not observation_type
            or verified.status is not status_type.VERIFIED
            or verified.verifier != expected_verifier
            or verified.model_dump() != observation.model_dump()
        ):
            raise JournalServiceError(
                "Independent verification requires reconciliation"
            )

        verified_operation = build_journal_operation(
            request=verified.request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
        )

        if verified_operation != operation:
            raise JournalRequestError(
                "Verified request differs from recorded intent"
            )

        verification_reference = validate_text(
            verified.evidence_reference,
            512,
        )

        if verification_reference == reference:
            raise JournalRequestError(
                "Independent verification evidence is required"
            )

        now = _utc_now()

        if not (
            previous.recorded_at
            <= verified.checked_at
            <= now
        ):
            raise JournalServiceError(
                "Verification timestamp is inconsistent"
            )

        if not (
            timedelta(0)
            <= now - verified.checked_at
            <= timedelta(seconds=30)
        ):
            raise JournalServiceError(
                "Independent verification evidence is stale"
            )

        entry = JournalEntry(
            operation=previous.operation,
            status=JournalStatus.VERIFIED,
            revision=previous.revision + 1,
            recorded_at=now,
            outcome=previous.outcome,
            executor=previous.executor,
            execution_completed_at=previous.execution_completed_at,
            execution_evidence_reference=(
                previous.execution_evidence_reference
            ),
            verifier=verified.verifier,
            verified_at=verified.checked_at,
            verification_evidence_reference=(
                verification_reference
            ),
            reason=(
                "Independent verification metadata recorded; "
                "no subsequent execution authority granted"
            ),
        )

        if stage_evidence_repository is not None:
            from app.services.recovery_predecessor_evidence import (
                PredecessorEvidence,
            )

            evidence = PredecessorEvidence(
                request=request,
                execution=execution,
                observation=verified,
                execution_evidence_reference=reference,
            )

            return self._repository.append_entry(
                entry,
                expected_revision=previous.revision,
                stage_evidence_repository=stage_evidence_repository,
                stage_evidence=evidence,
            )

        return self._repository.append_entry(
            entry,
            expected_revision=previous.revision,
        )

    def record_external_service_verification(
        self,
        *,
        request: StageRequest,
        attempt_id: str,
        lock_acquired_at: datetime,
        safety: object,
        probes: tuple,
        probe_repository: object,
        policy: object,
        verifier: object,
        expected_provider: str,
        expected_verifier: str,
        evidence_reference: str,
        aggregate_authorization=None,
    ) -> JournalEntry:
        """Record aggregate external service verification metadata.

        The caller must supply the complete probe history and its
        owned persistent repository. Both histories must agree.

        Interrupted or incomplete histories require reconciliation.
        This method does not perform probes or authorize finalization.
        """

        from datetime import timedelta

        from app.db.external_service_probe_journal_repository import (
            ExternalServiceProbeJournalRepository,
        )
        from app.models.external_service_probe_journal import (
            validate_probe_journal_history,
        )

        from app.models.recovery_execution_journal import (
            JournalExecutionOutcome,
            RecoveryExecutionStage,
        )
        from app.models.external_service_verification import (
            ExternalServiceVerificationRequest,
            ExternalServiceProbeResult,
            ExternalServiceVerificationResult,
            ExternalServiceVerificationStatus,
        )
        from app.services.external_service_policy import (
            ExternalServicePolicy,
            ExternalServiceAction,
        )
        from app.services.external_service_verifier import (
            ExternalServiceVerifier,
        )

        from app.core.external_service_probe_authorization import (
            _AggregateAuthorization,
        )

        if type(aggregate_authorization) is not _AggregateAuthorization:
            raise JournalRequestError(
                "Live aggregate authorization is required"
            )

        def validate_text(value, limit):
            if (
                type(value) is not str
                or not 1 <= len(value) <= limit
                or value != value.strip()
                or any(
                    ord(char) < 32 or ord(char) == 127
                    for char in value
                )
            ):
                raise JournalRequestError(
                    "Invalid aggregate evidence identifier"
                )

            return value

        expected_provider = validate_text(
            expected_provider,
            128,
        )

        expected_verifier = validate_text(
            expected_verifier,
            128,
        )

        evidence_reference = validate_text(
            evidence_reference,
            512,
        )

        if (
            expected_provider.startswith("internal:")
            or expected_verifier.startswith("internal:")
            or expected_provider == expected_verifier
        ):
            raise JournalRequestError(
                "Independent service verifier is required"
            )

        if type(request) is not ExternalServiceVerificationRequest:
            raise JournalRequestError(
                "Invalid external service request"
            )

        if type(policy) is not ExternalServicePolicy:
            raise JournalRequestError(
                "Invalid external service policy"
            )

        if type(verifier) is not ExternalServiceVerifier:
            raise JournalRequestError(
                "Invalid external service verifier"
            )

        if type(probe_repository) is not (
            ExternalServiceProbeJournalRepository
        ):
            raise JournalRequestError(
                "Persistent probe repository is required"
            )

        if (
            probe_repository._connection
                is not self._repository._connection
            or probe_repository._attempt_id != attempt_id
            or probe_repository._lock_acquired_at
                != lock_acquired_at
            or probe_repository._expected_provider
                != expected_provider
        ):
            raise JournalRequestError(
                "Aggregate probe repository context mismatch"
            )

        probe_repository._process_lock.assert_owned()

        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
        )

        if operation.stage is not RecoveryExecutionStage.EXTERNAL_SERVICE:
            raise JournalRequestError(
                "Invalid external service stage"
            )

        previous = self._repository.get_latest(
            operation.operation_id
        )

        if (
            previous is None
            or previous.operation != operation
            or previous.status is not JournalStatus.DISPATCHING
            or previous.revision != 1
        ):
            raise JournalServiceError(
                "External service operation requires reconciliation"
            )

        if (
            type(probes) is not tuple
            or not 1 <= len(probes) <= 64
        ):
            raise JournalRequestError(
                "Complete service probe history is required"
            )

        for probe in probes:
            if type(probe) is not ExternalServiceProbeResult:
                raise JournalRequestError(
                    "Invalid service probe evidence"
                )

            if (
                probe.provider != expected_provider
                or probe.started_at < previous.recorded_at
            ):
                raise JournalRequestError(
                    "Probe identity or dispatch timestamp mismatch"
                )

            supplied_operation = build_journal_operation(
                request=probe.request,
                attempt_id=attempt_id,
                lock_acquired_at=lock_acquired_at,
            )

            if supplied_operation != operation:
                raise JournalRequestError(
                    "Probe request differs from recorded intent"
                )

        def load_persisted_history(expected_status):
            probe_repository._process_lock.assert_owned()

            history = probe_repository.get_aggregate_history(
                request=request,
                expected_status=expected_status,
            )

            validate_probe_journal_history(history)

            if any(
                entry.operation != operation
                or entry.dispatch_recorded_at
                    != previous.recorded_at
                for entry in history
            ):
                raise JournalServiceError(
                    "Persisted aggregate operation mismatch"
                )

            probe_repository._process_lock.assert_owned()

            return history

        persisted_history = load_persisted_history(
            JournalStatus.DISPATCHING
        )

        persisted_probes = tuple(
            entry.probe
            for entry in persisted_history
        )

        if probes != persisted_probes:
            raise JournalRequestError(
                "Supplied probes differ from persisted history"
            )

        aggregate_authorization._begin(
            journal_service=self,
            request=request,
            safety=safety,
            probes=probes,
            probe_repository=probe_repository,
            policy=policy,
            verifier=verifier,
            expected_provider=expected_provider,
            expected_verifier=expected_verifier,
        )

        # All subsequent evaluation uses persisted observations.
        probes = persisted_probes

        def require_persisted_history(expected_status):
            if load_persisted_history(
                expected_status
            ) != persisted_history:
                raise JournalServiceError(
                    "Persisted aggregate history changed"
                )

        def require_policy_candidate():
            decision = policy.assess_outcome(
                request=request,
                safety=safety,
                probes=probes,
                evidence_reference=evidence_reference,
            )

            if (
                decision.action
                is not ExternalServiceAction.FINALIZATION_CANDIDATE
            ):
                raise JournalServiceError(
                    "External service policy requires reconciliation"
                )

        def verify_aggregate():
            require_policy_candidate()

            result = verifier.verify(
                request=request,
                safety=safety,
                probes=probes,
                evidence_reference=evidence_reference,
            )

            if (
                type(result) is not ExternalServiceVerificationResult
                or result.status
                is not ExternalServiceVerificationStatus.VERIFIED
                or result.verified is not True
                or result.verifier != expected_verifier
                or result.request != request
                or result.probes != probes
                or result.evidence_reference != evidence_reference
            ):
                raise JournalServiceError(
                    "Aggregate service verification is uncertain"
                )

            return result

        initial_verification = verify_aggregate()

        last_probe = probes[-1]

        reference = validate_text(
            last_probe.evidence_reference,
            512,
        )

        if (
            not last_probe.successful
            or reference == evidence_reference
        ):
            raise JournalServiceError(
                "Independent aggregate evidence is required"
            )

        now = _utc_now()

        deadline = request.requested_at + timedelta(
            seconds=request.verification_window_seconds
        )

        if not (
            previous.recorded_at
            <= last_probe.checked_at
            <= now
            < deadline
        ):
            raise JournalServiceError(
                "Service evidence timestamp is inconsistent"
            )

        require_persisted_history(
            JournalStatus.DISPATCHING
        )

        probe_repository._process_lock.assert_owned()

        result_candidate = (
            JournalEntry(
                operation=operation,
                status=JournalStatus.RESULT_RECORDED,
                revision=2,
                recorded_at=now,
                outcome=JournalExecutionOutcome.PROBE_RECORDED,
                executor=expected_provider,
                execution_completed_at=last_probe.checked_at,
                execution_evidence_reference=reference,
                reason=(
                    "Final probe metadata recorded after "
                    "aggregate policy assessment"
                ),
            )
        )

        aggregate_authorization._prepare(
            journal_service=self,
            candidate=result_candidate,
            history=persisted_history,
            verification=initial_verification,
        )

        recorded = self._repository.append_entry(
            result_candidate,
            expected_revision=1,
            probe_repository=probe_repository,
            aggregate_request=request,
            aggregate_history=persisted_history,
            aggregate_authorization=aggregate_authorization,
        )

        # Reassess after the result commit. A failure here leaves
        # RESULT_RECORDED and must not be treated as VERIFIED.

        require_persisted_history(
            JournalStatus.RESULT_RECORDED
        )

        verified = verify_aggregate()

        now = _utc_now()

        if not (
            recorded.recorded_at
            <= verified.checked_at
            <= now
            < deadline
        ):
            raise JournalServiceError(
                "Aggregate verification timestamp is inconsistent"
            )

        if not (
            timedelta(0)
            <= now - verified.checked_at
            <= timedelta(seconds=30)
        ):
            raise JournalServiceError(
                "Aggregate verification evidence is stale"
            )

        require_persisted_history(
            JournalStatus.RESULT_RECORDED
        )

        probe_repository._process_lock.assert_owned()

        verified_candidate = (
            JournalEntry(
                operation=recorded.operation,
                status=JournalStatus.VERIFIED,
                revision=3,
                recorded_at=now,
                outcome=recorded.outcome,
                executor=recorded.executor,
                execution_completed_at=(
                    recorded.execution_completed_at
                ),
                execution_evidence_reference=(
                    recorded.execution_evidence_reference
                ),
                verifier=verified.verifier,
                verified_at=verified.checked_at,
                verification_evidence_reference=(
                    verified.evidence_reference
                ),
                reason=(
                    "Aggregate external service verification "
                    "recorded; probe count="
                    + str(len(probes))
                    + "; no finalization authority granted"
                ),
            )
        )

        aggregate_authorization._prepare(
            journal_service=self,
            candidate=verified_candidate,
            history=persisted_history,
            verification=verified,
        )

        verified_entry = self._repository.append_entry(
            verified_candidate,
            expected_revision=2,
            probe_repository=probe_repository,
            aggregate_request=request,
            aggregate_history=persisted_history,
            aggregate_authorization=aggregate_authorization,
        )
        aggregate_authorization._assert_complete()
        return verified_entry

    def _record_interruption(
        self,
        *,
        request: StageRequest,
        attempt_id: str,
        lock_acquired_at: datetime,
        status: JournalStatus,
        reason: str,
    ) -> JournalEntry:
        """Persist a conservative interruption decision.

        Does not change the recovery event, release its lock,
        retry execution, or authorize subsequent operations.
        """

        if (
            type(reason) is not str
            or not 1 <= len(reason) <= 1024
            or reason != reason.strip()
            or any(
                ord(char) < 32 or ord(char) == 127
                for char in reason
            )
        ):
            raise JournalRequestError(
                "Invalid interruption reason"
            )

        if status not in {
            JournalStatus.RECONCILE_REQUIRED,
            JournalStatus.HOLD,
        }:
            raise JournalRequestError(
                "Invalid interruption status"
            )

        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
        )

        previous = self._repository.get_latest(
            operation.operation_id
        )

        if previous is None:
            raise JournalServiceError(
                "Execution intent does not exist"
            )

        if previous.operation != operation:
            raise JournalRequestError(
                "Interruption request differs from recorded intent"
            )

        allowed = {
            JournalStatus.RECONCILE_REQUIRED: {
                JournalStatus.INTENT_RECORDED,
                JournalStatus.DISPATCHING,
                JournalStatus.RESULT_RECORDED,
            },
            JournalStatus.HOLD: {
                JournalStatus.INTENT_RECORDED,
                JournalStatus.DISPATCHING,
                JournalStatus.RESULT_RECORDED,
                JournalStatus.RECONCILE_REQUIRED,
            },
        }

        if previous.status not in allowed[status]:
            raise JournalServiceError(
                "Operation is not eligible for interruption"
            )

        now = _utc_now()

        if now < previous.recorded_at:
            raise JournalServiceError(
                "Interruption timestamp is inconsistent"
            )

        entry = JournalEntry(
            operation=previous.operation,
            status=status,
            revision=previous.revision + 1,
            recorded_at=now,
            outcome=previous.outcome,
            executor=previous.executor,
            execution_completed_at=(
                previous.execution_completed_at
            ),
            execution_evidence_reference=(
                previous.execution_evidence_reference
            ),
            reason=reason,
        )

        return self._repository.append_entry(
            entry,
            expected_revision=previous.revision,
        )

    def record_reconcile_required(
        self,
        *,
        request: StageRequest,
        attempt_id: str,
        lock_acquired_at: datetime,
        reason: str,
    ) -> JournalEntry:
        """Record uncertain execution without retrying it."""

        return self._record_interruption(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
            status=JournalStatus.RECONCILE_REQUIRED,
            reason=reason,
        )

    def record_hold(
        self,
        *,
        request: StageRequest,
        attempt_id: str,
        lock_acquired_at: datetime,
        reason: str,
    ) -> JournalEntry:
        """Record a terminal journal HOLD without releasing the lock."""

        return self._record_interruption(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
            status=JournalStatus.HOLD,
            reason=reason,
        )
