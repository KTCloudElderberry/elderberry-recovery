"""Read-only predecessor evidence metadata validation.

This module does not open database connections, dispatch
operations, mutate recovery state or grant execution authority.
"""

from dataclasses import dataclass
from datetime import datetime

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    RecoveryExecutionStage,
    STAGE_ORDER,
)

from app.services.recovery_execution_journal import (
    StageRequest,
    build_journal_operation,
)

from app.models.primary_fencing import FencingRequest
from app.models.primary_fencing import FencingExecutionResult
from app.models.primary_fencing import FencingVerificationResult
from app.models.cnpg_promotion import CNPGPromotionRequest
from app.models.cnpg_promotion import CNPGPromotionExecutionResult
from app.models.cnpg_promotion import CNPGPromotionVerificationResult
from app.models.postgres_write_verification import PostgresWriteRequest
from app.models.postgres_write_verification import PostgresWriteExecutionResult
from app.models.postgres_write_verification import PostgresWriteVerificationResult
from app.models.cloudflare_dns import CloudflareDNSRequest
from app.models.cloudflare_dns import CloudflareDNSExecutionResult
from app.models.cloudflare_dns import CloudflareDNSVerificationResult


class PredecessorEvidenceError(RuntimeError):
    """Predecessor evidence does not match journal metadata."""


@dataclass(frozen=True)
class PredecessorEvidence:
    request: StageRequest
    execution: object
    observation: object
    execution_evidence_reference: str | None = None


_CONTRACTS = {
    RecoveryExecutionStage.PRIMARY_FENCING: (
        FencingRequest,
        FencingExecutionResult,
        FencingVerificationResult,
        "REQUESTED",
        True,
    ),
    RecoveryExecutionStage.CNPG_PROMOTION: (
        CNPGPromotionRequest,
        CNPGPromotionExecutionResult,
        CNPGPromotionVerificationResult,
        "REQUESTED",
        True,
    ),
    RecoveryExecutionStage.POSTGRES_WRITE: (
        PostgresWriteRequest,
        PostgresWriteExecutionResult,
        PostgresWriteVerificationResult,
        "COMMITTED",
        False,
    ),
    RecoveryExecutionStage.CLOUDFLARE_DNS: (
        CloudflareDNSRequest,
        CloudflareDNSExecutionResult,
        CloudflareDNSVerificationResult,
        "UPDATED",
        False,
    ),
}


def _validated_model(value, expected_type):
    if type(value) is not expected_type:
        raise PredecessorEvidenceError(
            "Unexpected evidence model type"
        )

    validated = expected_type.model_validate(
        value.model_dump()
    )

    if validated != value:
        raise PredecessorEvidenceError(
            "Evidence changed during validation"
        )

    return validated


def _validate_one(*, entry, evidence):
    entry = _validated_model(
        entry,
        JournalEntry,
    )

    if entry.status is not JournalStatus.VERIFIED:
        raise PredecessorEvidenceError(
            "Predecessor is not independently verified"
        )

    if type(evidence) is not PredecessorEvidence:
        raise PredecessorEvidenceError(
            "Invalid predecessor evidence type"
        )

    contract = _CONTRACTS.get(
        entry.operation.stage
    )

    if contract is None:
        raise PredecessorEvidenceError(
            "Unsupported predecessor stage"
        )

    (
        request_type,
        execution_type,
        observation_type,
        expected_outcome,
        explicit_reference,
    ) = contract

    request = _validated_model(
        evidence.request,
        request_type,
    )

    execution = _validated_model(
        evidence.execution,
        execution_type,
    )

    observation = _validated_model(
        evidence.observation,
        observation_type,
    )

    execution_request = _validated_model(
        execution.request,
        request_type,
    )

    observation_request = _validated_model(
        observation.request,
        request_type,
    )

    if (
        execution_request != request
        or observation_request != request
    ):
        raise PredecessorEvidenceError(
            "Embedded evidence request mismatch"
        )

    operation = build_journal_operation(
        request=request,
        attempt_id=entry.operation.attempt_id,
        lock_acquired_at=entry.operation.lock_acquired_at,
    )

    if operation != entry.operation:
        raise PredecessorEvidenceError(
            "Predecessor request digest or identity mismatch"
        )

    if (
        entry.outcome is None
        or entry.outcome.value != expected_outcome
        or execution.status.value != expected_outcome
        or execution.executor != entry.executor
        or execution.completed_at
            != entry.execution_completed_at
    ):
        raise PredecessorEvidenceError(
            "Predecessor execution metadata mismatch"
        )

    if (
        observation.status.value != "VERIFIED"
        or observation.verifier != entry.verifier
        or observation.checked_at != entry.verified_at
    ):
        raise PredecessorEvidenceError(
            "Predecessor verification metadata mismatch"
        )

    if explicit_reference:
        reference = evidence.execution_evidence_reference
    else:
        reference = execution.evidence_reference

        if (
            evidence.execution_evidence_reference is not None
            and evidence.execution_evidence_reference
                != reference
        ):
            raise PredecessorEvidenceError(
                "Conflicting execution evidence reference"
            )

    if (
        type(reference) is not str
        or not reference
        or reference != entry.execution_evidence_reference
    ):
        raise PredecessorEvidenceError(
            "Execution evidence reference mismatch"
        )

    verification_reference = (
        observation.evidence_reference
    )

    if (
        type(verification_reference) is not str
        or not verification_reference
        or verification_reference
            != entry.verification_evidence_reference
        or verification_reference == reference
    ):
        raise PredecessorEvidenceError(
            "Verification evidence reference mismatch"
        )

    if (
        not entry.executor
        or not entry.verifier
        or entry.executor == entry.verifier
        or entry.executor.startswith("internal:")
        or entry.verifier.startswith("internal:")
    ):
        raise PredecessorEvidenceError(
            "Invalid independent evidence identities"
        )

    if not (
        request.requested_at
        <= execution.completed_at
        <= observation.checked_at
        <= entry.recorded_at
    ):
        raise PredecessorEvidenceError(
            "Predecessor evidence chronology mismatch"
        )

    return PredecessorEvidence(
        request=request,
        execution=execution,
        observation=observation,
        execution_evidence_reference=reference,
    )


def validate_predecessor_evidence(
    *,
    request: StageRequest,
    attempt_id: str,
    lock_acquired_at: datetime,
    predecessors: tuple[JournalEntry, ...],
    evidence: tuple[PredecessorEvidence, ...],
) -> tuple[PredecessorEvidence, ...]:
    """Bind evidence metadata to an exact predecessor chain.

    The caller must obtain the journal snapshot under the
    owned recovery process lock and separately run the
    configured stage safety gates.

    Matching metadata does not prove evidence authenticity
    and does not grant execution authority.
    """

    try:
        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
        )

        if (
            operation.stage not in _CONTRACTS
            and operation.stage
                is not RecoveryExecutionStage.EXTERNAL_SERVICE
        ):
            raise PredecessorEvidenceError(
                "Unsupported recovery stage"
            )

        index = STAGE_ORDER.index(operation.stage)

        if (
            type(predecessors) is not tuple
            or type(evidence) is not tuple
            or len(predecessors) != index
            or len(evidence) != index
        ):
            raise PredecessorEvidenceError(
                "Unexpected predecessor evidence count"
            )

        validated = []

        for position, (entry, supplied) in enumerate(
            zip(predecessors, evidence)
        ):
            entry = _validated_model(
                entry,
                JournalEntry,
            )

            previous = entry.operation

            if (
                previous.stage != STAGE_ORDER[position]
                or previous.event_id != operation.event_id
                or previous.incident_id != operation.incident_id
                or previous.attempt_id != operation.attempt_id
                or previous.lock_acquired_at
                    != operation.lock_acquired_at
                or previous.operation_id
                    != operation.predecessor_operation_ids[position]
                or previous.predecessor_operation_ids
                    != operation.predecessor_operation_ids[:position]
                or entry.recorded_at > operation.requested_at
            ):
                raise PredecessorEvidenceError(
                    "Predecessor chain context mismatch"
                )

            validated.append(
                _validate_one(
                    entry=entry,
                    evidence=supplied,
                )
            )

        return tuple(validated)

    except PredecessorEvidenceError:
        raise

    except Exception as exc:
        raise PredecessorEvidenceError(
            "Predecessor evidence validation failed"
        ) from exc
