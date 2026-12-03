"""Fail-closed CNPG promotion execution interface.

No live Kubernetes mutation backend is enabled.

Safety metadata alone cannot authorize promotion.
A REQUESTED result represents request submission only,
not successful PostgreSQL promotion.
"""

from datetime import datetime, timedelta, timezone
from typing import Protocol

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
    CNPGPromotionExecutionResult,
    CNPGPromotionExecutionStatus,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
    CNPGPromotionSafetyResult,
    CNPGPromotionSafetyStatus,
)


MAX_PROMOTION_REQUEST_AGE = timedelta(seconds=30)


class CNPGPromotionBackend(Protocol):
    """Contract for a future authorized mutation backend.

    Implementations must use trusted target configuration,
    enforce target UID preconditions, apply bounded timeouts,
    and support operation-level duplicate protection.

    This interface does not grant execution authority.
    """

    def submit(
        self,
        request: CNPGPromotionRequest,
    ) -> CNPGPromotionExecutionResult:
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
        <= MAX_PROMOTION_REQUEST_AGE
    )


class CNPGPromotionExecutor:
    """Validate promotion execution prerequisites.

    The backend is deliberately never invoked until
    trusted execution authorization is implemented.
    """

    def __init__(
        self,
        *,
        config: CNPGPromotionSafetyConfig,
        backend: CNPGPromotionBackend | None = None,
    ):
        if not isinstance(
            config,
            CNPGPromotionSafetyConfig,
        ):
            raise ValueError(
                "Invalid CNPG promotion configuration"
            )

        self._config = config
        self._backend = backend

    @staticmethod
    def _result(
        request: CNPGPromotionRequest,
        status: CNPGPromotionExecutionStatus,
        reason: str,
    ) -> CNPGPromotionExecutionResult:
        return CNPGPromotionExecutionResult(
            request=request,
            status=status,
            executor="internal:cnpg-promotion",
            completed_at=max(
                datetime.now(timezone.utc),
                request.requested_at,
            ),
            reason=reason,
        )

    def execute(
        self,
        *,
        request: CNPGPromotionRequest,
        safety: CNPGPromotionSafetyResult | None,
    ) -> CNPGPromotionExecutionResult:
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

        now = datetime.now(timezone.utc)

        if request.requested_at > now:
            raise ValueError(
                "Promotion request timestamp is in the future"
            )

        def failed(reason):
            return self._result(
                request,
                CNPGPromotionExecutionStatus.FAILED,
                reason,
            )

        try:
            if not _is_fresh(
                request.requested_at,
                now,
            ):
                return failed(
                    "CNPG promotion request is stale"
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
                return failed(
                    "CNPG promotion target mismatch"
                )

            if not isinstance(
                safety,
                CNPGPromotionSafetyResult,
            ):
                return failed(
                    "Promotion safety assessment is unavailable"
                )

            if (
                safety.status
                is not CNPGPromotionSafetyStatus.PASSED
            ):
                return failed(
                    "Promotion safety assessment did not pass"
                )

            if not isinstance(
                safety.request,
                CNPGPromotionRequest,
            ):
                return failed(
                    "Invalid safety assessment request"
                )

            assessed_request = (
                CNPGPromotionRequest.model_validate(
                    safety.request.model_dump()
                )
            )

            if assessed_request != request:
                return failed(
                    "Promotion safety request mismatch"
                )

            if not _is_fresh(
                safety.checked_at,
                now,
            ):
                return failed(
                    "Promotion safety assessment is stale or invalid"
                )

            if safety.checked_at < request.requested_at:
                return failed(
                    "Safety assessment predates promotion request"
                )

            if self._backend is None:
                return failed(
                    "CNPG promotion backend is unavailable"
                )

            # A passing metadata assessment is not authorization.
            # Do not call self._backend.submit here.
            # Atomic authorization and durable operation tracking
            # must be implemented before live execution is enabled.

            return failed(
                "Trusted CNPG promotion authorization "
                "is not implemented"
            )

        except Exception:
            return failed(
                "CNPG promotion prerequisite validation failed"
            )


def validate_cnpg_promotion_execution_result(
    *,
    request: CNPGPromotionRequest,
    result: CNPGPromotionExecutionResult | None,
    expected_executor: str,
) -> CNPGPromotionExecutionResult:
    """Validate submission result metadata only.

    This function does not verify actual promotion,
    authenticate evidence, or authorize subsequent stages.
    """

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

    if (
        not isinstance(expected_executor, str)
        or not expected_executor.strip()
        or expected_executor != expected_executor.strip()
        or len(expected_executor) > 128
    ):
        raise ValueError(
            "Invalid expected promotion executor"
        )

    now = datetime.now(timezone.utc)

    if request.requested_at > now:
        raise ValueError(
            "Promotion request timestamp is in the future"
        )

    def unknown(reason):
        return CNPGPromotionExecutionResult(
            request=request,
            status=CNPGPromotionExecutionStatus.UNKNOWN,
            executor="internal:cnpg-promotion-validation",
            completed_at=max(
                datetime.now(timezone.utc),
                request.requested_at,
            ),
            reason=reason,
        )

    try:
        if not _is_fresh(
            request.requested_at,
            now,
        ):
            return unknown(
                "CNPG promotion request is stale"
            )

        if not isinstance(
            result,
            CNPGPromotionExecutionResult,
        ):
            return unknown(
                "Promotion execution result is unavailable"
            )

        result = (
            CNPGPromotionExecutionResult.model_validate(
                result.model_dump()
            )
        )

        if result.request != request:
            return unknown(
                "Promotion execution request mismatch"
            )

        if result.executor != expected_executor:
            return unknown(
                "Promotion executor identity mismatch"
            )

        if not _is_fresh(
            result.completed_at,
            now,
        ):
            return unknown(
                "Promotion execution result is stale or future-dated"
            )

        return result

    except Exception:
        return unknown(
            "Promotion execution result validation failed"
        )
