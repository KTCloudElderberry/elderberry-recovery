"""AWS asynchronous fencing metadata validation.

This module does not establish evidence authenticity,
persistent fencing or promotion authority.

The caller must independently establish infrastructure
evidence before recording a verified recovery stage.
"""

from dataclasses import dataclass

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionResult,
    FencingExecutionStatus,
    FencingVerificationResult,
    FencingVerificationStatus,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
)

from app.services.aws_fencing_journal_freshness import (
    assess_journal_fencing_freshness,
)


@dataclass(frozen=True)
class AWSAsyncFencingDecision:

    valid: bool
    reason: str

    @property
    def promotion_authorized(self):
        return False

    @property
    def retry_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False

    @property
    def persistent_fence_confirmed(self):
        return False

    @property
    def write_block_confirmed(self):
        return False


def assess_async_fencing_metadata(
    *,
    request,
    execution,
    observation,
    configured_target_id,
    expected_verifier,
    execution_evidence_reference,
    journal_repository,
    process_lock,
    context_guard,
):
    def reject(reason):
        return AWSAsyncFencingDecision(
            valid=False,
            reason=reason,
        )

    if type(process_lock) is not RecoveryProcessLock:
        raise ValueError("Invalid process lock")

    if type(journal_repository) is not (
        RecoveryExecutionJournalRepository
    ):
        raise ValueError("Invalid journal repository")

    if not callable(context_guard):
        raise ValueError("Missing recovery context guard")

    connection = journal_repository._connection

    def guard():
        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Unexpected transaction")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

        if context_guard() is not True:
            raise RuntimeError("Recovery context changed")

        process_lock.assert_owned()

    def valid_text(value, limit):
        return (
            type(value) is str
            and 1 <= len(value) <= limit
            and value == value.strip()
            and not any(
                ord(char) < 32 or ord(char) == 127
                for char in value
            )
        )

    guard()

    try:
        if (
            type(request) is not FencingRequest
            or type(execution) is not FencingExecutionResult
            or type(observation) is not FencingVerificationResult
        ):
            return reject("INVALID_EVIDENCE_TYPES")

        request = FencingRequest.model_validate(
            request.model_dump()
        )

        execution = FencingExecutionResult.model_validate(
            execution.model_dump()
        )

        observation = (
            FencingVerificationResult.model_validate(
                observation.model_dump()
            )
        )

        if (
            not valid_text(configured_target_id, 512)
            or request.target_id != configured_target_id
        ):
            return reject("FENCING_TARGET_MISMATCH")

        if (
            execution.request != request
            or observation.request != request
        ):
            return reject("FENCING_REQUEST_MISMATCH")

        if (
            execution.executor != "aws:eks-fencing"
            or execution.status
                is not FencingExecutionStatus.REQUESTED
        ):
            return reject("INVALID_EXECUTION_RESULT")

        if (
            not valid_text(expected_verifier, 128)
            or expected_verifier.startswith("internal:")
            or expected_verifier == execution.executor
            or observation.verifier != expected_verifier
        ):
            return reject("INVALID_VERIFIER_IDENTITY")

        if (
            observation.status
                is not FencingVerificationStatus.VERIFIED
            or observation.write_block_confirmed is not True
            or observation.persistent_fence_confirmed is not True
        ):
            return reject("PERSISTENT_FENCING_UNVERIFIED")

        if (
            not valid_text(execution_evidence_reference, 512)
            or not valid_text(
                observation.evidence_reference, 512
            )
            or execution_evidence_reference
                == observation.evidence_reference
        ):
            return reject("INVALID_EVIDENCE_REFERENCE")

        latest = journal_repository.get_latest(
            request.operation_id
        )

        if latest is None:
            return reject("MISSING_FENCING_JOURNAL")

        operation = latest.operation

        if (
            operation.stage.value != "PRIMARY_FENCING"
            or latest.status.value != "RESULT_RECORDED"
            or latest.revision != 2
        ):
            return reject("INVALID_JOURNAL_STATE")

        supplied_operation = build_journal_operation(
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
        )

        if supplied_operation != operation:
            return reject("JOURNAL_REQUEST_MISMATCH")

        if (
            latest.executor != execution.executor
            or latest.execution_completed_at
                != execution.completed_at
            or latest.outcome.value
                != execution.status.value
            or latest.execution_evidence_reference
                != execution_evidence_reference
        ):
            return reject("JOURNAL_EXECUTION_MISMATCH")

        def bound_context():
            guard()

            return (
                journal_repository.get_latest(
                    request.operation_id
                ) == latest
            )

        freshness = assess_journal_fencing_freshness(
            journal_repository=journal_repository,
            process_lock=process_lock,
            operation_id=request.operation_id,
            observation_checked_at=observation.checked_at,
            context_guard=bound_context,
        )

        if freshness.valid is not True:
            return reject(freshness.reason)

        if bound_context() is not True:
            return reject("JOURNAL_CONTEXT_CHANGED")

        return AWSAsyncFencingDecision(
            valid=True,
            reason="AWS_ASYNC_METADATA_VALID",
        )

    except Exception:
        guard()
        return reject("AWS_ASYNC_VALIDATION_FAILED")
