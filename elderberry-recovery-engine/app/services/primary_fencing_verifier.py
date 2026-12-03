"""Primary Fencing evidence validation.

This module validates internal evidence metadata only.
It does not establish evidence authenticity, execute fencing,
or authorize database promotion.
"""

from datetime import datetime, timedelta, timezone
from typing import Protocol

from app.models.primary_fencing import (
    FencingExecutionResult,
    FencingExecutionStatus,
    FencingRequest,
    FencingVerificationResult,
    FencingVerificationStatus,
)


MAX_VERIFICATION_AGE = timedelta(seconds=30)


class PrimaryFencingVerificationBackend(Protocol):
    """Contract for a future independent evidence collector.

    Implementations must verify the configured target using
    trusted infrastructure sources and bounded network timeouts.

    Unreachability alone must never be treated as proof
    of successful or persistent fencing.
    """

    def observe(
        self,
        request: FencingRequest,
    ) -> FencingVerificationResult:
        ...


class PrimaryFencingVerifier:
    """Validate fencing evidence without granting execution authority.

    Live evidence collection is deliberately not enabled.
    """

    def __init__(
        self,
        *,
        configured_target_id: str,
        expected_executor: str,
        expected_verifier: str,
    ):
        for value, limit in (
            (configured_target_id, 512),
            (expected_executor, 128),
            (expected_verifier, 128),
        ):
            if (
                not isinstance(value, str)
                or not value.strip()
                or len(value) > limit
                or value != value.strip()
            ):
                raise ValueError(
                    "Invalid fencing verification configuration"
                )

        if expected_executor == expected_verifier:
            raise ValueError(
                "Executor and verifier identities must differ"
            )

        self._configured_target_id = configured_target_id
        self._expected_executor = expected_executor
        self._expected_verifier = expected_verifier

    @staticmethod
    def _unknown(
        request: FencingRequest,
        reason: str,
    ) -> FencingVerificationResult:
        return FencingVerificationResult(
            request=request,
            status=FencingVerificationStatus.UNKNOWN,
            verifier="internal:fencing-verification",
            checked_at=max(
                datetime.now(timezone.utc),
                request.requested_at,
            ),
            reason=reason,
            write_block_confirmed=False,
            persistent_fence_confirmed=False,
        )

    def verify(
        self,
        *,
        request: FencingRequest,
        execution: FencingExecutionResult | None,
        observation: FencingVerificationResult | None,
    ) -> FencingVerificationResult:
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

        def unknown(reason):
            return self._unknown(
                request,
                reason,
            )

        try:
            if (
                request.target_id
                != self._configured_target_id
            ):
                return unknown(
                    "Fencing target does not match configuration"
                )

            if (
                now - request.requested_at
                > MAX_VERIFICATION_AGE
            ):
                return unknown(
                    "Fencing request is stale"
                )

            if not isinstance(
                execution,
                FencingExecutionResult,
            ):
                return unknown(
                    "Fencing execution result is unavailable"
                )

            execution = FencingExecutionResult.model_validate(
                execution.model_dump()
            )

            if execution.request != request:
                return unknown(
                    "Fencing execution request mismatch"
                )

            if (
                execution.executor
                != self._expected_executor
            ):
                return unknown(
                    "Fencing executor identity mismatch"
                )

            if (
                execution.status
                != FencingExecutionStatus.REQUESTED
            ):
                return unknown(
                    "Fencing execution is not confirmed as requested"
                )

            if execution.completed_at > now:
                return unknown(
                    "Fencing execution timestamp is in the future"
                )

            if (
                now - execution.completed_at
                > MAX_VERIFICATION_AGE
            ):
                return unknown(
                    "Fencing execution result is stale"
                )

            if not isinstance(
                observation,
                FencingVerificationResult,
            ):
                return unknown(
                    "Independent fencing evidence is unavailable"
                )

            observation = (
                FencingVerificationResult.model_validate(
                    observation.model_dump()
                )
            )

            if observation.request != request:
                return unknown(
                    "Fencing observation request mismatch"
                )

            if (
                observation.verifier
                != self._expected_verifier
            ):
                return unknown(
                    "Fencing verifier identity mismatch"
                )

            if (
                observation.verifier
                == execution.executor
            ):
                return unknown(
                    "Fencing observation is not independent"
                )

            if observation.checked_at > now:
                return unknown(
                    "Fencing observation timestamp is in the future"
                )

            if (
                observation.checked_at
                < execution.completed_at
            ):
                return unknown(
                    "Fencing observation predates execution result"
                )

            if (
                now - observation.checked_at
                > MAX_VERIFICATION_AGE
            ):
                return unknown(
                    "Fencing observation is stale"
                )

            if (
                observation.status
                == FencingVerificationStatus.NOT_FENCED
            ):
                return observation

            if (
                observation.status
                != FencingVerificationStatus.VERIFIED
            ):
                return unknown(
                    "Primary fencing could not be verified"
                )

            if (
                observation.write_block_confirmed
                is not True
            ):
                return unknown(
                    "Primary write blocking is not confirmed"
                )

            if (
                observation.persistent_fence_confirmed
                is not True
            ):
                return unknown(
                    "Persistent primary fencing is not confirmed"
                )

            if not observation.evidence_reference:
                return unknown(
                    "Fencing evidence reference is missing"
                )

            # This is validated metadata only.
            # No evidence authenticity or promotion authority
            # is established by this return value.
            return observation

        except Exception:
            return unknown(
                "Primary fencing evidence validation failed"
            )
