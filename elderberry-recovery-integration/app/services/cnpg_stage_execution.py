"""Isolated CNPG stage execution integration.

This module does not enable production mutation.
A successful SDK receipt is not promotion verification.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
import os

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
    CNPGPromotionExecutionResult,
    CNPGPromotionExecutionStatus,
)

from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)

from app.services.recovery_stage_safety import (
    RecoveryStageSafetyService,
)

from app.core.recovery_execution_authorization import (
    RecoveryExecutionAuthorization,
)

from app.services.cnpg_promotion_sdk import (
    IsolatedCNPGSDK,
    _check_database,
    install_schema,
    submit_isolated_promotion,
)


@dataclass(frozen=True)
class CNPGStageDecision:
    reason: str
    receipt_persisted: bool = False
    journal_result_persisted: bool = False
    hold_recorded: bool = False
    reconcile_required: bool = False
    verification_candidate: bool = False

    @property
    def retry_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def next_stage_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


def execute_isolated_cnpg_stage(
    *,
    connection,
    request,
    cluster,
    sdk,
    stage_service,
    safety_service,
    authorization,
    evidence,
):
    if os.environ.get(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED"
    ) != "true":
        raise RuntimeError("Automatic recovery disabled")

    _check_database(connection)

    contracts = (
        (request, CNPGPromotionRequest),
        (sdk, IsolatedCNPGSDK),
        (stage_service, RecoveryStageExecutionService),
        (safety_service, RecoveryStageSafetyService),
        (authorization, RecoveryExecutionAuthorization),
    )

    for value, expected_type in contracts:
        if type(value) is not expected_type:
            raise ValueError("Invalid stage dependency")

    request = CNPGPromotionRequest.model_validate(
        request.model_dump()
    )

    if stage_service._connection is not connection:
        raise RuntimeError("Stage database mismatch")

    if safety_service._connection is not connection:
        raise RuntimeError("Safety database mismatch")

    process_lock = stage_service._process_lock

    process_lock.assert_owned()

    if (
        safety_service._process_lock is not process_lock
        or authorization._process_lock is not process_lock
    ):
        raise RuntimeError("Process lock context mismatch")

    if type(evidence) is not tuple or len(evidence) != 1:
        raise ValueError("Fencing evidence required")

    install_schema(connection)

    existing = connection.execute("""
        SELECT state
        FROM main.cnpg_sdk_submissions
        WHERE operation_id = ?
    """, (request.operation_id,)).fetchone()

    if existing is not None:
        return CNPGStageDecision(
            reason="CNPG_EXISTING_SUBMISSION_REQUIRES_REVIEW",
            reconcile_required=True,
        )

    # The existing stage service must validate predecessor
    # evidence and consume single-use dispatch eligibility.
    assessment, dispatch = (
        stage_service.prepare_mutation_dispatch(
            request=request,
            safety_service=safety_service,
            authorization=authorization,
            evidence=evidence,
        )
    )

    def interrupt(reason, *, receipt_persisted=False):
        process_lock.assert_owned()

        stage_service.interrupt_stage(
            request=request,
            reason=reason,
        )

        return CNPGStageDecision(
            reason=reason,
            receipt_persisted=receipt_persisted,
            hold_recorded=True,
            reconcile_required=True,
        )

    try:
        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Unexpected transaction")

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise RuntimeError("Automatic recovery disabled")

        receipt = submit_isolated_promotion(
            connection=connection,
            request=request,
            cluster=cluster,
            sdk=sdk,
        )

        process_lock.assert_owned()

    except Exception:
        return interrupt(
            "CNPG_SUBMISSION_RECONCILIATION_REQUIRED"
        )

    if (
        receipt.accepted is not True
        or receipt.reconcile_required is not False
    ):
        return interrupt(
            "CNPG_RESPONSE_RECONCILIATION_REQUIRED",
            receipt_persisted=True,
        )

    try:
        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        result = CNPGPromotionExecutionResult(
            request=request,
            status=CNPGPromotionExecutionStatus.REQUESTED,
            executor="isolated:cnpg-sdk",
            completed_at=datetime.now(timezone.utc),
            reason="CNPG_PATCH_ACCEPTED_NOT_VERIFIED",
        )

        entry = stage_service._journal.record_result(
            request=request,
            attempt_id=dispatch.operation.attempt_id,
            lock_acquired_at=(
                dispatch.operation.lock_acquired_at
            ),
            result=result,
            expected_executor="isolated:cnpg-sdk",
            execution_evidence_reference=(
                "isolated:cnpg:"
                + request.operation_id
            ),
        )

        if (
            entry.operation != dispatch.operation
            or entry.status.value != "RESULT_RECORDED"
            or entry.revision != 2
        ):
            raise RuntimeError("Unexpected journal result")

        process_lock.assert_owned()

    except Exception:
        return interrupt(
            "CNPG_JOURNAL_RESULT_RECONCILIATION_REQUIRED",
            receipt_persisted=True,
        )

    return CNPGStageDecision(
        reason="CNPG_INDEPENDENT_VERIFICATION_REQUIRED",
        receipt_persisted=True,
        journal_result_persisted=True,
        verification_candidate=True,
    )
