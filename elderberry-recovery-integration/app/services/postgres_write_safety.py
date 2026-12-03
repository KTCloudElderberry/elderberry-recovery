"""Post-promotion PostgreSQL write safety assessment.

This module validates metadata and internal observation interfaces.
It does not connect to PostgreSQL, execute SQL, change recovery
state, release locks, or grant mutation authority.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
import re
import time

from app.models.cnpg_promotion import (
    CNPGPromotionExecutionResult,
    CNPGPromotionVerificationResult,
    CNPGPromotionVerificationStatus,
)
from app.models.primary_fencing import (
    FencingExecutionResult,
    FencingVerificationResult,
    FencingVerificationStatus,
)
from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.cnpg_promotion_verifier import (
    CNPGPromotionVerifier,
)
from app.services.primary_fencing_verifier import (
    PrimaryFencingVerifier,
)


MAX_WRITE_EVIDENCE_AGE = timedelta(seconds=30)


class PostgresWriteSafetyStatus(str, Enum):
    PASSED = "PASSED"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True)
class PostgresWriteSafetyResult:
    status: PostgresWriteSafetyStatus
    request: PostgresWriteRequest | None
    checked_at: datetime
    reason: str


@dataclass(frozen=True)
class PostgresWriteSafetyConfig:
    promotion_config: CNPGPromotionSafetyConfig
    promotion_executor: str
    promotion_verifier: str
    database_target_id: str
    database_name: str
    probe_schema: str
    probe_table: str
    observation_provider: str

    def __post_init__(self):
        if not isinstance(
            self.promotion_config,
            CNPGPromotionSafetyConfig,
        ):
            raise ValueError("Invalid promotion configuration")

        fields = (
            (self.promotion_executor, 128),
            (self.promotion_verifier, 128),
            (self.database_target_id, 512),
            (self.database_name, 63),
            (self.probe_schema, 63),
            (self.probe_table, 63),
            (self.observation_provider, 128),
        )

        for value, limit in fields:
            if (
                type(value) is not str
                or not value
                or value != value.strip()
                or len(value) > limit
            ):
                raise ValueError(
                    "Invalid write safety configuration"
                )

        if self.promotion_executor == self.promotion_verifier:
            raise ValueError(
                "Promotion executor and verifier must differ"
            )

        for value in (
            self.database_name,
            self.probe_schema,
            self.probe_table,
        ):
            if not re.fullmatch(
                r"[a-z_][a-z0-9_]{0,62}",
                value,
            ):
                raise ValueError("Invalid SQL identifier")

        if (
            self.probe_schema in (
                "public",
                "information_schema",
            )
            or self.probe_schema.startswith("pg_")
        ):
            raise ValueError(
                "A dedicated verification schema is required"
            )


@dataclass(frozen=True)
class PostgresWriteExecutionContext:
    event_id: str
    incident_id: str
    failure_type: str
    recovery_status: str
    incident_status: str
    lock_owner: str
    lock_acquired_at: datetime


@dataclass(frozen=True)
class PostgresPostPromotionEvidence:
    request: PostgresWriteRequest
    provider: str
    checked_at: datetime
    evidence_reference: str
    recovery_site_ready: bool
    persistent_fencing_confirmed: bool
    primary_role_confirmed: bool
    operator_state_confirmed: bool
    database_identity_confirmed: bool
    probe_target_confirmed: bool


ContextReader = Callable[
    [str],
    PostgresWriteExecutionContext | None,
]

EvidenceProvider = Callable[
    [PostgresWriteRequest],
    PostgresPostPromotionEvidence | None,
]


def _aware(value):
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() is not None
    )


def _is_fresh(timestamp, current):
    return (
        _aware(timestamp)
        and timedelta(0)
        <= current - timestamp
        <= MAX_WRITE_EVIDENCE_AGE
    )


def _context_error(context, request, current):
    if not isinstance(
        context,
        PostgresWriteExecutionContext,
    ):
        return "Execution context is unavailable"

    if (
        context.event_id != request.event_id
        or context.incident_id != request.incident_id
    ):
        return "Recovery identity mismatch"

    if context.failure_type != "SITE_OUTAGE":
        return "Unsupported failure type"

    if context.incident_status != "OPEN":
        return "Incident is not open"

    if context.recovery_status != "RECOVERING":
        return "Recovery is not in RECOVERING state"

    if context.lock_owner != request.event_id:
        return "Recovery does not own the global lock"

    if (
        not _aware(context.lock_acquired_at)
        or context.lock_acquired_at > current
        or context.lock_acquired_at > request.requested_at
    ):
        return "Invalid lock acquisition timestamp"

    return None


class PostgresWriteSafetyGate:
    """Assess write safety without granting execution authority."""

    def __init__(
        self,
        *,
        config: PostgresWriteSafetyConfig,
    ):
        if not isinstance(
            config,
            PostgresWriteSafetyConfig,
        ):
            raise ValueError(
                "Invalid write safety configuration"
            )

        self._config = config

        promotion_config = config.promotion_config

        self._fencing_verifier = PrimaryFencingVerifier(
            configured_target_id=(
                promotion_config.primary_target_id
            ),
            expected_executor=(
                promotion_config.fencing_executor
            ),
            expected_verifier=(
                promotion_config.fencing_verifier
            ),
        )

        self._promotion_verifier = CNPGPromotionVerifier(
            config=promotion_config,
            expected_executor=config.promotion_executor,
            expected_verifier=config.promotion_verifier,
        )

    def assess(
        self,
        *,
        manual_fencing_evidence=None,
        connection=None,
        process_lock=None,
        request: PostgresWriteRequest,
        fencing_execution: FencingExecutionResult | None,
        fencing_observation: FencingVerificationResult | None,
        promotion_execution: CNPGPromotionExecutionResult | None,
        promotion_observation: CNPGPromotionVerificationResult | None,
        context_reader: ContextReader | None,
        evidence_provider: EvidenceProvider | None,
    ) -> PostgresWriteSafetyResult:
        validated_request = None

        def blocked(reason):
            return PostgresWriteSafetyResult(
                status=PostgresWriteSafetyStatus.BLOCKED,
                request=validated_request,
                checked_at=datetime.now(timezone.utc),
                reason=reason,
            )

        try:
            started_at = datetime.now(timezone.utc)
            started_monotonic = time.monotonic()

            if not isinstance(
                request,
                PostgresWriteRequest,
            ):
                return blocked("Invalid write request")

            validated_request = (
                PostgresWriteRequest.model_validate(
                    request.model_dump()
                )
            )

            request = validated_request

            if not _is_fresh(
                request.requested_at,
                started_at,
            ):
                return blocked(
                    "Write request is stale or future-dated"
                )

            config = self._config
            promotion_config = config.promotion_config

            requested_target = (
                request.kubernetes_cluster_id,
                request.namespace,
                request.cluster_name,
                request.cluster_uid,
                request.database_target_id,
                request.database_name,
                request.probe_schema,
                request.probe_table,
            )

            configured_target = (
                promotion_config.kubernetes_cluster_id,
                promotion_config.namespace,
                promotion_config.cluster_name,
                promotion_config.cluster_uid,
                config.database_target_id,
                config.database_name,
                config.probe_schema,
                config.probe_table,
            )

            if requested_target != configured_target:
                return blocked(
                    "Write target does not match configuration"
                )

            if not callable(context_reader):
                return blocked(
                    "Internal execution context reader is unavailable"
                )

            if not callable(evidence_provider):
                return blocked(
                    "Post-promotion evidence provider is unavailable"
                )

            initial_context = context_reader(
                request.event_id
            )

            error = _context_error(
                initial_context,
                request,
                datetime.now(timezone.utc),
            )

            if error:
                return blocked(error)

            if manual_fencing_evidence is not None:
                from app.services.manual_downstream_fencing import (
                    validate_downstream_manual_fencing,
                )

                if (
                    fencing_execution is not None
                    or fencing_observation is not None
                ):
                    return blocked(
                        "Conflicting fencing authorities"
                    )

                manual_assessment = validate_downstream_manual_fencing(
                    connection=connection,
                    process_lock=process_lock,
                    request=request,
                    evidence=manual_fencing_evidence,
                    lock_acquired_at=initial_context.lock_acquired_at,
                    expected_target_id=promotion_config.primary_target_id,
                )

                fencing_order = (
                    manual_fencing_evidence.operation.requested_at,
                    manual_fencing_evidence.recorded_at,
                )

                fencing_freshness = (
                    manual_assessment.checked_at,
                )

            else:
                if not isinstance(
                    fencing_execution,
                    FencingExecutionResult,
                ):
                    return blocked(
                        "Fencing execution evidence is unavailable"
                    )

                if not isinstance(
                    fencing_observation,
                    FencingVerificationResult,
                ):
                    return blocked(
                        "Independent fencing evidence is unavailable"
                    )

                if (
                    fencing_observation.write_block_confirmed
                    is not True
                    or fencing_observation.persistent_fence_confirmed
                    is not True
                ):
                    return blocked(
                        "Persistent fencing is not confirmed"
                    )

                fencing_execution = (
                    FencingExecutionResult.model_validate(
                        fencing_execution.model_dump()
                    )
                )

                fencing_observation = (
                    FencingVerificationResult.model_validate(
                        fencing_observation.model_dump()
                    )
                )

                fencing_request = fencing_execution.request

                if (
                    fencing_request.event_id != request.event_id
                    or fencing_request.incident_id
                    != request.incident_id
                    or fencing_request.operation_id
                    != request.fencing_operation_id
                    or fencing_request.target_id
                    != promotion_config.primary_target_id
                ):
                    return blocked(
                        "Fencing operation identity mismatch"
                    )

                verified_fencing = self._fencing_verifier.verify(
                    request=fencing_request,
                    execution=fencing_execution,
                    observation=fencing_observation,
                )

                if (
                    verified_fencing.status
                    is not FencingVerificationStatus.VERIFIED
                ):
                    return blocked(
                        "Primary fencing verification did not pass"
                    )

                fencing_order = (
                    fencing_request.requested_at,
                    fencing_execution.completed_at,
                    verified_fencing.checked_at,
                )

                fencing_freshness = fencing_order

            if not isinstance(
                promotion_execution,
                CNPGPromotionExecutionResult,
            ):
                return blocked(
                    "Promotion execution evidence is unavailable"
                )

            if not isinstance(
                promotion_observation,
                CNPGPromotionVerificationResult,
            ):
                return blocked(
                    "Independent promotion evidence is unavailable"
                )

            promotion_execution = (
                CNPGPromotionExecutionResult.model_validate(
                    promotion_execution.model_dump()
                )
            )

            promotion_observation = (
                CNPGPromotionVerificationResult.model_validate(
                    promotion_observation.model_dump()
                )
            )

            promotion_request = promotion_execution.request

            if (
                promotion_request.event_id
                != request.event_id
                or promotion_request.incident_id
                != request.incident_id
                or promotion_request.operation_id
                != request.promotion_operation_id
                or promotion_request.fencing_operation_id
                != request.fencing_operation_id
                or promotion_request.kubernetes_cluster_id
                != request.kubernetes_cluster_id
                or promotion_request.namespace
                != request.namespace
                or promotion_request.cluster_name
                != request.cluster_name
                or promotion_request.cluster_uid
                != request.cluster_uid
            ):
                return blocked(
                    "Promotion operation identity mismatch"
                )

            verified_promotion = (
                self._promotion_verifier.verify(
                    request=promotion_request,
                    execution=promotion_execution,
                    observation=promotion_observation,
                )
            )

            if (
                verified_promotion.status
                is not CNPGPromotionVerificationStatus.VERIFIED
            ):
                return blocked(
                    "CNPG promotion verification did not pass"
                )

            if (
                verified_promotion.observed_primary_instance
                != request.primary_instance
            ):
                return blocked(
                    "Promoted primary instance mismatch"
                )

            ordered_fencing = (
                initial_context.lock_acquired_at,
                *fencing_order,
                promotion_request.requested_at,
            )

            if any(
                earlier > later
                for earlier, later in zip(
                    ordered_fencing,
                    ordered_fencing[1:],
                )
            ):
                return blocked(
                    "Fencing operation timestamps are inconsistent"
                )

            if not (
                promotion_request.requested_at
                <= promotion_execution.completed_at
                <= verified_promotion.checked_at
                <= request.requested_at
            ):
                return blocked(
                    "Recovery operation timestamps are inconsistent"
                )

            collection_started_at = datetime.now(
                timezone.utc
            )

            evidence = evidence_provider(request)

            if not isinstance(
                evidence,
                PostgresPostPromotionEvidence,
            ):
                return blocked(
                    "Invalid post-promotion evidence"
                )

            if (
                not isinstance(
                    evidence.request,
                    PostgresWriteRequest,
                )
                or evidence.request != request
                or evidence.provider
                != config.observation_provider
            ):
                return blocked(
                    "Post-promotion evidence identity mismatch"
                )

            if (
                type(evidence.evidence_reference) is not str
                or not evidence.evidence_reference.strip()
                or len(evidence.evidence_reference) > 512
            ):
                return blocked(
                    "Post-promotion evidence reference is missing"
                )

            if manual_fencing_evidence is not None:
                if (
                    manual_assessment.accepted is not True
                    or manual_assessment.independently_verified
                        is not False
                    or manual_assessment.execution_authorized
                        is not False
                    or evidence.persistent_fencing_confirmed
                        is not False
                ):
                    return blocked(
                        "Manual fencing authority mismatch"
                    )

                refreshed_manual_assessment = (
                    validate_downstream_manual_fencing(
                        connection=connection,
                        process_lock=process_lock,
                        request=request,
                        evidence=manual_fencing_evidence,
                        lock_acquired_at=(
                            initial_context.lock_acquired_at
                        ),
                        expected_target_id=(
                            promotion_config.primary_target_id
                        ),
                    )
                )

                if (
                    refreshed_manual_assessment.accepted
                        is not True
                    or refreshed_manual_assessment.independently_verified
                        is not False
                    or refreshed_manual_assessment.execution_authorized
                        is not False
                ):
                    return blocked(
                        "Manual fencing revalidation failed"
                    )

                fencing_freshness = (
                    *fencing_freshness,
                    refreshed_manual_assessment.checked_at,
                )

            elif evidence.persistent_fencing_confirmed is not True:
                return blocked(
                    "Independent persistent fencing is not confirmed"
                )

            confirmations = (
                evidence.recovery_site_ready,
                evidence.primary_role_confirmed,
                evidence.operator_state_confirmed,
                evidence.database_identity_confirmed,
                evidence.probe_target_confirmed,
            )

            if any(
                value is not True
                for value in confirmations
            ):
                return blocked(
                    "Required post-promotion checks did not pass"
                )

            latest_context = context_reader(
                request.event_id
            )

            current = datetime.now(timezone.utc)

            error = _context_error(
                latest_context,
                request,
                current,
            )

            if error:
                return blocked(error)

            if latest_context != initial_context:
                return blocked(
                    "Recovery context changed during assessment"
                )

            if (
                current < started_at
                or collection_started_at < started_at
                or current < collection_started_at
            ):
                return blocked(
                    "Clock moved backwards during assessment"
                )

            elapsed = (
                time.monotonic() - started_monotonic
            )

            if not (
                0 <= elapsed
                <= MAX_WRITE_EVIDENCE_AGE.total_seconds()
            ):
                return blocked(
                    "Write safety assessment exceeded time limit"
                )

            if (
                not _aware(evidence.checked_at)
                or evidence.checked_at < collection_started_at
            ):
                return blocked(
                    "Evidence predates current assessment"
                )

            for timestamp in (
                started_at,
                request.requested_at,
                *fencing_freshness,
                promotion_request.requested_at,
                promotion_execution.completed_at,
                verified_promotion.checked_at,
                evidence.checked_at,
            ):
                if not _is_fresh(timestamp, current):
                    return blocked(
                        "Write safety evidence is stale or future-dated"
                    )

            return PostgresWriteSafetyResult(
                status=PostgresWriteSafetyStatus.PASSED,
                request=request,
                checked_at=current,
                reason=(
                    "Post-promotion safety metadata checks passed; "
                    "write execution authority is not granted"
                ),
            )

        except Exception:
            return blocked(
                "PostgreSQL write safety assessment failed"
            )
