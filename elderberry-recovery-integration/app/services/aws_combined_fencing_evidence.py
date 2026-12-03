"""Combined AWS metadata and durable evidence validation.

This module does not establish persistent fencing.
It grants no recovery execution authority.
"""

from dataclasses import dataclass

from app.services.aws_async_fencing_verifier import (
    assess_async_fencing_metadata,
)

from app.services.aws_durable_fencing_evidence import (
    assess_durable_fencing_evidence,
)


@dataclass(frozen=True)
class AWSCombinedEvidenceDecision:

    valid: bool
    reason: str
    update_id: str | None = None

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


def assess_combined_fencing_evidence(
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
        return AWSCombinedEvidenceDecision(
            valid=False,
            reason=reason,
        )

    def metadata():
        return assess_async_fencing_metadata(
            request=request,
            execution=execution,
            observation=observation,
            configured_target_id=configured_target_id,
            expected_verifier=expected_verifier,
            execution_evidence_reference=(
                execution_evidence_reference
            ),
            journal_repository=journal_repository,
            process_lock=process_lock,
            context_guard=context_guard,
        )

    def assert_no_authority(decision):
        return all(
            getattr(decision, name, None) is False
            for name in (
                "promotion_authorized",
                "retry_authorized",
                "lock_release_authorized",
                "persistent_fence_confirmed",
                "write_block_confirmed",
            )
        )

    first_metadata = metadata()

    if first_metadata.valid is not True:
        return reject(first_metadata.reason)

    if not assert_no_authority(first_metadata):
        return reject("UNEXPECTED_METADATA_AUTHORITY")

    connection = journal_repository._connection

    def durable():
        return assess_durable_fencing_evidence(
            connection=connection,
            process_lock=process_lock,
            operation_id=request.operation_id,
            observation_checked_at=observation.checked_at,
            context_guard=context_guard,
        )

    first_durable = durable()

    if first_durable.valid is not True:
        return reject(first_durable.reason)

    if not assert_no_authority(first_durable):
        return reject("UNEXPECTED_DURABLE_AUTHORITY")

    if execution_evidence_reference != (
        "aws:eks:update:" + first_durable.update_id
    ):
        return reject("COMBINED_UPDATE_ID_MISMATCH")

    second_metadata = metadata()

    if second_metadata != first_metadata:
        return reject("METADATA_VALIDATION_CHANGED")

    second_durable = durable()

    if second_durable != first_durable:
        return reject("DURABLE_VALIDATION_CHANGED")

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

    return AWSCombinedEvidenceDecision(
        valid=True,
        reason="AWS_COMBINED_EVIDENCE_VALID",
        update_id=first_durable.update_id,
    )
