"""Fail-closed Primary Fencing execution interface.

No live infrastructure execution is enabled by this module.
A successful request submission must never authorize promotion.
"""

from datetime import datetime, timedelta, timezone
from typing import Protocol

from app.models.primary_fencing import (
    FencingExecutionResult,
    FencingExecutionStatus,
    FencingRequest,
)


MAX_REQUEST_AGE = timedelta(seconds=30)


class PrimaryFencingBackend(Protocol):
    """Contract for a future trusted fencing backend.

    Implementations must enforce target authorization,
    operation idempotency and bounded network timeouts.

    A timeout does not establish that an operation failed
    or that no infrastructure changes occurred.
    """

    def submit(
        self,
        request: FencingRequest,
    ) -> FencingExecutionResult:
        ...


class PrimaryFencingExecutor:
    """Validate internal requests and deny unauthorized execution.

    The backend is deliberately not invoked until durable
    execution authorization has been implemented.
    """

    def __init__(
        self,
        *,
        configured_target_id: str | None = None,
        backend: PrimaryFencingBackend | None = None,
    ):
        if configured_target_id is not None:
            if (
                not isinstance(configured_target_id, str)
                or not configured_target_id.strip()
                or len(configured_target_id) > 512
                or configured_target_id
                != configured_target_id.strip()
            ):
                raise ValueError(
                    "Invalid configured fencing target"
                )

        self._configured_target_id = configured_target_id
        self._backend = backend

    @staticmethod
    def _result(
        request: FencingRequest,
        status: FencingExecutionStatus,
        reason: str,
    ) -> FencingExecutionResult:
        completed_at = max(
            datetime.now(timezone.utc),
            request.requested_at,
        )

        return FencingExecutionResult(
            request=request,
            status=status,
            executor="internal:primary-fencing",
            completed_at=completed_at,
            reason=reason,
        )

    def execute(
        self,
        request: FencingRequest,
    ) -> FencingExecutionResult:
        if not isinstance(request, FencingRequest):
            raise ValueError(
                "Invalid fencing request"
            )

        request = FencingRequest.model_validate(
            request.model_dump()
        )

        now = datetime.now(timezone.utc)

        if request.requested_at > now:
            raise ValueError(
                "Fencing request timestamp is in the future"
            )

        if now - request.requested_at > MAX_REQUEST_AGE:
            return self._result(
                request,
                FencingExecutionStatus.FAILED,
                "Fencing request is stale",
            )

        if self._configured_target_id is None:
            return self._result(
                request,
                FencingExecutionStatus.UNKNOWN,
                "Trusted fencing target is not configured",
            )

        if request.target_id != self._configured_target_id:
            return self._result(
                request,
                FencingExecutionStatus.FAILED,
                "Fencing target does not match configuration",
            )

        if self._backend is None:
            return self._result(
                request,
                FencingExecutionStatus.UNKNOWN,
                "Primary fencing backend is unavailable",
            )

        # A supplied backend is not execution authorization.
        # Do not invoke it until the durable execution gate,
        # attempt identity and stage journal are integrated.

        return self._result(
            request,
            FencingExecutionStatus.FAILED,
            "Trusted fencing execution authorization "
            "is not implemented",
        )


def validate_fencing_execution_result(
    *,
    request: FencingRequest,
    result: FencingExecutionResult,
    expected_executor: str,
) -> FencingExecutionResult:
    """Validate backend result metadata without granting authority."""

    if not isinstance(request, FencingRequest):
        raise ValueError(
            "Invalid fencing request"
        )

    request = FencingRequest.model_validate(
        request.model_dump()
    )

    if (
        not isinstance(expected_executor, str)
        or not expected_executor.strip()
        or len(expected_executor) > 128
        or expected_executor != expected_executor.strip()
    ):
        raise ValueError(
            "Invalid expected executor"
        )

    now = datetime.now(timezone.utc)

    if request.requested_at > now:
        raise ValueError(
            "Fencing request timestamp is in the future"
        )

    def unknown(reason):
        return PrimaryFencingExecutor._result(
            request,
            FencingExecutionStatus.UNKNOWN,
            reason,
        )

    try:
        if not isinstance(result, FencingExecutionResult):
            return unknown(
                "Invalid fencing execution result"
            )

        result = FencingExecutionResult.model_validate(
            result.model_dump()
        )

        if result.request != request:
            return unknown(
                "Fencing execution request mismatch"
            )

        if result.executor != expected_executor:
            return unknown(
                "Fencing executor identity mismatch"
            )

        if result.completed_at > now:
            return unknown(
                "Fencing execution timestamp is in the future"
            )

        if now - result.completed_at > MAX_REQUEST_AGE:
            return unknown(
                "Fencing execution result is stale"
            )

        if now - request.requested_at > MAX_REQUEST_AGE:
            return unknown(
                "Fencing execution request is stale"
            )

        return result

    except Exception:
        return unknown(
            "Fencing execution result validation failed"
        )
