"""Independent CNPG promotion observation validation.

This module validates supplied observation metadata.

It does not collect live infrastructure evidence,
authenticate evidence sources, execute SQL statements,
or authorize database writes and DNS changes.
"""

from datetime import datetime, timedelta, timezone
from typing import Protocol

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
    CNPGPromotionExecutionResult,
    CNPGPromotionExecutionStatus,
    CNPGPromotionVerificationResult,
    CNPGPromotionVerificationStatus,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.cnpg_promotion_executor import (
    validate_cnpg_promotion_execution_result,
)


MAX_PROMOTION_VERIFICATION_AGE = timedelta(seconds=30)


class CNPGPromotionVerificationBackend(Protocol):
    """Contract for a future independent read-only observer.

    Implementations must independently confirm the exact
    Kubernetes cluster, CNPG resource UID, primary identity,
    PostgreSQL role, and operator state.

    No implementation is invoked by this module.
    """

    def observe(
        self,
        request: CNPGPromotionRequest,
    ) -> CNPGPromotionVerificationResult:
        ...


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
        <= MAX_PROMOTION_VERIFICATION_AGE
    )


class CNPGPromotionVerifier:
    """Validate independent promotion observation metadata."""

    def __init__(
        self,
        *,
        config: CNPGPromotionSafetyConfig,
        expected_executor: str,
        expected_verifier: str,
    ):
        if not isinstance(
            config,
            CNPGPromotionSafetyConfig,
        ):
            raise ValueError(
                "Invalid CNPG promotion configuration"
            )

        for value in (
            expected_executor,
            expected_verifier,
        ):
            if (
                not isinstance(value, str)
                or not value.strip()
                or value != value.strip()
                or len(value) > 128
            ):
                raise ValueError(
                    "Invalid promotion observer identity"
                )

        if expected_executor == expected_verifier:
            raise ValueError(
                "Promotion executor and verifier must differ"
            )

        self._config = config
        self._expected_executor = expected_executor
        self._expected_verifier = expected_verifier

    @staticmethod
    def _unknown(
        request: CNPGPromotionRequest,
        reason: str,
    ) -> CNPGPromotionVerificationResult:
        return CNPGPromotionVerificationResult(
            request=request,
            status=CNPGPromotionVerificationStatus.UNKNOWN,
            verifier="internal:cnpg-promotion-verification",
            checked_at=max(
                datetime.now(timezone.utc),
                request.requested_at,
            ),
            reason=reason,
            observed_cluster_uid=None,
            observed_primary_instance=None,
            primary_role_confirmed=False,
            operator_state_confirmed=False,
            evidence_reference=None,
        )

    def verify(
        self,
        *,
        request: CNPGPromotionRequest,
        execution: CNPGPromotionExecutionResult | None,
        observation: CNPGPromotionVerificationResult | None,
    ) -> CNPGPromotionVerificationResult:
        if not isinstance(
            request,
            CNPGPromotionRequest,
        ):
            raise ValueError(
                "Invalid CNPG promotion request"
            )

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        started_at = datetime.now(timezone.utc)

        if request.requested_at > started_at:
            raise ValueError(
                "Promotion request timestamp is in the future"
            )

        def unknown(reason):
            return self._unknown(request, reason)

        try:
            if not _is_fresh(
                request.requested_at,
                started_at,
            ):
                return unknown(
                    "Promotion request is stale"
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
                return unknown(
                    "CNPG promotion target mismatch"
                )

            execution = (
                validate_cnpg_promotion_execution_result(
                    request=request,
                    result=execution,
                    expected_executor=self._expected_executor,
                )
            )

            if (
                execution.status
                is not CNPGPromotionExecutionStatus.REQUESTED
            ):
                return unknown(
                    "Promotion submission is not confirmed"
                )

            if not isinstance(
                observation,
                CNPGPromotionVerificationResult,
            ):
                return unknown(
                    "Independent promotion observation is unavailable"
                )

            # Reject malformed boolean values before
            # reconstructing the supplied observation.
            if (
                type(observation.primary_role_confirmed)
                is not bool
                or type(observation.operator_state_confirmed)
                is not bool
            ):
                return unknown(
                    "Invalid promotion confirmation types"
                )

            observation = (
                CNPGPromotionVerificationResult.model_validate(
                    observation.model_dump()
                )
            )

            if observation.request != request:
                return unknown(
                    "Promotion observation request mismatch"
                )

            if (
                observation.verifier
                != self._expected_verifier
            ):
                return unknown(
                    "Promotion verifier identity mismatch"
                )

            if observation.verifier == execution.executor:
                return unknown(
                    "Promotion observation is not independent"
                )

            if (
                observation.observed_cluster_uid
                != request.cluster_uid
            ):
                return unknown(
                    "Observed CNPG cluster UID is unavailable or mismatched"
                )

            current = datetime.now(timezone.utc)

            if current < started_at:
                return unknown(
                    "Clock moved backwards during promotion verification"
                )

            if observation.checked_at < execution.completed_at:
                return unknown(
                    "Promotion observation predates submission result"
                )

            for timestamp in (
                request.requested_at,
                execution.completed_at,
                observation.checked_at,
            ):
                if not _is_fresh(timestamp, current):
                    return unknown(
                        "Promotion evidence is stale or future-dated"
                    )

            if (
                observation.status
                is CNPGPromotionVerificationStatus.NOT_PROMOTED
            ):
                if observation.evidence_reference is None:
                    return unknown(
                        "Negative promotion evidence is unavailable"
                    )

                return observation

            if (
                observation.status
                is not CNPGPromotionVerificationStatus.VERIFIED
            ):
                return unknown(
                    "Promotion completion is unknown"
                )

            if (
                observation.primary_role_confirmed
                is not True
                or observation.operator_state_confirmed
                is not True
            ):
                return unknown(
                    "Required promotion confirmations are missing"
                )

            if observation.observed_primary_instance is None:
                return unknown(
                    "Observed PostgreSQL primary identity is unavailable"
                )

            if observation.evidence_reference is None:
                return unknown(
                    "Promotion evidence reference is unavailable"
                )

            # Metadata validation only.
            # This result does not grant mutation authority.
            return observation

        except Exception:
            return unknown(
                "CNPG promotion observation validation failed"
            )
