"""CNPG promotion safety metadata assessment.

This module combines fencing evidence validation and
pre-promotion safety revalidation.

A passing assessment does not authenticate infrastructure
evidence, authorize mutations, or execute promotion.
"""

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
import time

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
)
from app.models.primary_fencing import (
    FencingExecutionResult,
    FencingVerificationResult,
    FencingVerificationStatus,
)
from app.services.primary_fencing_verifier import (
    PrimaryFencingVerifier,
)
from app.services.pre_execution_revalidation import (
    RevalidationPhase,
    RevalidationResult,
    RevalidationStatus,
    revalidate_before_execution,
)
from app.services.trusted_infrastructure_provider import (
    TrustedInfrastructureProvider,
)


MAX_PROMOTION_EVIDENCE_AGE = timedelta(seconds=30)


class CNPGPromotionSafetyStatus(str, Enum):
    PASSED = "PASSED"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True)
class CNPGPromotionSafetyResult:
    status: CNPGPromotionSafetyStatus
    request: CNPGPromotionRequest | None
    checked_at: datetime
    reason: str


@dataclass(frozen=True)
class CNPGPromotionSafetyConfig:
    primary_target_id: str
    kubernetes_cluster_id: str
    namespace: str
    cluster_name: str
    cluster_uid: str
    fencing_executor: str
    fencing_verifier: str

    def __post_init__(self):
        fields = (
            (self.primary_target_id, 512),
            (self.kubernetes_cluster_id, 512),
            (self.namespace, 63),
            (self.cluster_name, 253),
            (self.cluster_uid, 128),
            (self.fencing_executor, 128),
            (self.fencing_verifier, 128),
        )

        for value, limit in fields:
            if (
                not isinstance(value, str)
                or not value.strip()
                or value != value.strip()
                or len(value) > limit
            ):
                raise ValueError(
                    "Invalid promotion safety configuration"
                )

        if self.fencing_executor == self.fencing_verifier:
            raise ValueError(
                "Fencing executor and verifier must differ"
            )


def _is_fresh(timestamp, current):
    if (
        not isinstance(timestamp, datetime)
        or timestamp.tzinfo is None
        or timestamp.utcoffset() is None
    ):
        return False

    return (
        timedelta(0)
        <= current - timestamp
        <= MAX_PROMOTION_EVIDENCE_AGE
    )


class CNPGPromotionSafetyGate:
    """Assess promotion safety without granting execution authority."""

    def __init__(
        self,
        *,
        config: CNPGPromotionSafetyConfig,
    ):
        if not isinstance(
            config,
            CNPGPromotionSafetyConfig,
        ):
            raise ValueError(
                "Invalid promotion safety configuration"
            )

        self._config = config

        self._fencing_verifier = PrimaryFencingVerifier(
            configured_target_id=config.primary_target_id,
            expected_executor=config.fencing_executor,
            expected_verifier=config.fencing_verifier,
        )

    def assess(
        self,
        *,
        manual_fencing_evidence=None,
        process_lock=None,
        request: CNPGPromotionRequest,
        fencing_execution: FencingExecutionResult | None,
        fencing_observation: FencingVerificationResult | None,
        provider: TrustedInfrastructureProvider | None,
        connection: sqlite3.Connection | None = None,
        expected_lock_acquired_at: datetime | None = None,
    ) -> CNPGPromotionSafetyResult:
        validated_request = None

        def blocked(reason):
            return CNPGPromotionSafetyResult(
                status=CNPGPromotionSafetyStatus.BLOCKED,
                request=validated_request,
                checked_at=datetime.now(timezone.utc),
                reason=reason,
            )

        try:
            started_at = datetime.now(timezone.utc)
            started_monotonic = time.monotonic()

            if not isinstance(
                request,
                CNPGPromotionRequest,
            ):
                return blocked(
                    "Invalid CNPG promotion request"
                )

            validated_request = (
                CNPGPromotionRequest.model_validate(
                    request.model_dump()
                )
            )

            request = validated_request

            if not _is_fresh(
                request.requested_at,
                started_at,
            ):
                return blocked(
                    "Promotion request is stale or future-dated"
                )

            configured_target = (
                self._config.kubernetes_cluster_id,
                self._config.namespace,
                self._config.cluster_name,
                self._config.cluster_uid,
            )

            requested_target = (
                request.kubernetes_cluster_id,
                request.namespace,
                request.cluster_name,
                request.cluster_uid,
            )

            if requested_target != configured_target:
                return blocked(
                    "CNPG target does not match configuration"
                )

            if manual_fencing_evidence is not None:
                from app.models.manual_fencing_journal import (
                    ManualFencingJournalEvidence,
                )

                from app.db.recovery_execution_journal_repository import (
                    RecoveryExecutionJournalRepository,
                )

                from app.services.recovery_execution_journal import (
                    restore_journal_request,
                    FencingRequest,
                )

                if (
                    type(manual_fencing_evidence)
                        is not ManualFencingJournalEvidence
                    or fencing_execution is not None
                    or fencing_observation is not None
                    or connection is None
                    or process_lock is None
                    or expected_lock_acquired_at is None
                ):
                    return blocked(
                        "Invalid manual fencing authority"
                    )

                process_lock.assert_owned()

                operation = manual_fencing_evidence.operation

                if (
                    operation.event_id != request.event_id
                    or operation.incident_id != request.incident_id
                    or operation.operation_id
                        != request.fencing_operation_id
                    or operation.lock_acquired_at
                        != expected_lock_acquired_at
                    or manual_fencing_evidence.recorded_at
                        > request.requested_at
                ):
                    return blocked(
                        "Manual fencing operation mismatch"
                    )

                journal = RecoveryExecutionJournalRepository(
                    connection=connection,
                )

                stored_operation, stored_json = (
                    journal.load_durable_request(
                        operation_id=operation.operation_id,
                    )
                )

                if stored_operation != operation:
                    return blocked(
                        "Manual fencing request mismatch"
                    )

                original_request = restore_journal_request(
                    operation=stored_operation,
                    request_json=stored_json,
                )

                if (
                    type(original_request) is not FencingRequest
                    or original_request.target_id
                        != self._config.primary_target_id
                ):
                    return blocked(
                        "Manual fencing target mismatch"
                    )

                fencing_timestamps = ()

            else:
                if not isinstance(
                    fencing_execution,
                    FencingExecutionResult,
                ):
                    return blocked(
                        "Fencing execution result is unavailable"
                    )

                if not isinstance(
                    fencing_observation,
                    FencingVerificationResult,
                ):
                    return blocked(
                        "Independent fencing evidence is unavailable"
                    )

                # Check raw boolean values before Pydantic
                # revalidation can coerce malformed values.
                if (
                    fencing_observation.write_block_confirmed
                    is not True
                    or fencing_observation.persistent_fence_confirmed
                    is not True
                ):
                    return blocked(
                        "Required fencing confirmations are missing"
                    )

                execution = (
                    FencingExecutionResult.model_validate(
                        fencing_execution.model_dump()
                    )
                )

                observation = (
                    FencingVerificationResult.model_validate(
                        fencing_observation.model_dump()
                    )
                )

                fencing_request = execution.request

                if (
                    fencing_request.event_id != request.event_id
                    or fencing_request.incident_id
                    != request.incident_id
                    or fencing_request.operation_id
                    != request.fencing_operation_id
                ):
                    return blocked(
                        "Fencing operation identity mismatch"
                    )

                if (
                    fencing_request.target_id
                    != self._config.primary_target_id
                ):
                    return blocked(
                        "Primary fencing target mismatch"
                    )

                verified = self._fencing_verifier.verify(
                    request=fencing_request,
                    execution=execution,
                    observation=observation,
                )

                if (
                    verified.status
                    != FencingVerificationStatus.VERIFIED
                ):
                    return blocked(
                        "Primary fencing is not verified"
                    )

                if verified.checked_at > request.requested_at:
                    return blocked(
                        "Promotion request predates verified fencing"
                    )

                fencing_timestamps = (
                    fencing_request.requested_at,
                    execution.completed_at,
                    verified.checked_at,
                )

            if not isinstance(
                provider,
                TrustedInfrastructureProvider,
            ):
                return blocked(
                    "Internal infrastructure provider is unavailable"
                )

            revalidation = revalidate_before_execution(
                event_id=request.event_id,
                incident_id=request.incident_id,
                phase=RevalidationPhase.BEFORE_PROMOTION,
                provider=provider,
                **(
                    {}
                    if connection is None
                    and expected_lock_acquired_at is None
                    else {
                        "connection": connection,
                        "expected_lock_acquired_at":
                            expected_lock_acquired_at,
                    }
                ),
                **(
                    {
                        "manual_fencing_evidence":
                            manual_fencing_evidence,
                        "manual_request": request,
                        "process_lock": process_lock,
                    }
                    if manual_fencing_evidence is not None
                    else {}
                ),
        )

            if not isinstance(
                revalidation,
                RevalidationResult,
            ):
                return blocked(
                    "Invalid pre-promotion revalidation result"
                )

            if (
                revalidation.event_id != request.event_id
                or revalidation.phase
                is not RevalidationPhase.BEFORE_PROMOTION
            ):
                return blocked(
                    "Pre-promotion revalidation context mismatch"
                )

            if (
                revalidation.status
                is not RevalidationStatus.PASSED
            ):
                return blocked(
                    "Pre-promotion safety revalidation did not pass"
                )

            current = datetime.now(timezone.utc)

            if current < started_at:
                return blocked(
                    "Clock moved backwards during safety assessment"
                )

            if (
                time.monotonic() - started_monotonic
                > MAX_PROMOTION_EVIDENCE_AGE.total_seconds()
            ):
                return blocked(
                    "Promotion safety assessment exceeded time limit"
                )

            for timestamp in (
                started_at,
                request.requested_at,
                *fencing_timestamps,
            ):
                if not _is_fresh(timestamp, current):
                    return blocked(
                        "Promotion safety evidence expired"
                    )

            return CNPGPromotionSafetyResult(
                status=CNPGPromotionSafetyStatus.PASSED,
                request=request,
                checked_at=current,
                reason=(
                    "Promotion safety metadata checks passed; "
                    "execution authority is not granted"
                ),
            )

        except Exception:
            return blocked(
                "CNPG promotion safety assessment failed"
            )
