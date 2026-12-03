"""Fail-closed external service verification policy.

Decisions are advisory metadata only.

This module cannot execute probes, repeat infrastructure
mutations, finalize recovery, or release execution locks.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum

from app.models.external_service_verification import (
    ExternalServiceProbeResult,
    ExternalServiceVerificationRequest,
    ExternalServiceVerificationStatus,
)
from app.services.external_service_probe import (
    _validate_request,
    _matches_config,
    _deadline,
    _aware,
    _valid_identifier,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyConfig,
    ExternalServiceSafetyResult,
    ExternalServiceSafetyStatus,
)
from app.services.external_service_verifier import (
    ExternalServiceVerifier,
    _validate_historical_probe,
    MAX_PROBE_COUNT,
)


MAX_SUBMISSION_AGE = timedelta(seconds=30)
MAX_POLICY_SAFETY_AGE = timedelta(seconds=30)


class ExternalServiceAction(str, Enum):
    BLOCKED = "BLOCKED"
    AUTHORIZATION_REQUIRED = "AUTHORIZATION_REQUIRED"
    DUPLICATE = "DUPLICATE"
    RECHECK_REQUIRED = "RECHECK_REQUIRED"
    RECONCILE_REQUIRED = "RECONCILE_REQUIRED"
    HOLD = "HOLD"
    FINALIZATION_CANDIDATE = "FINALIZATION_CANDIDATE"


@dataclass(frozen=True)
class ExternalServicePolicyDecision:
    action: ExternalServiceAction
    operation_id: str | None
    reason: str

    @property
    def submission_allowed(self):
        return False

    @property
    def retry_allowed(self):
        return False

    @property
    def rollback_allowed(self):
        return False

    @property
    def finalization_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False


def _operation_ids(request):
    return {
        request.operation_id,
        request.fencing_operation_id,
        request.promotion_operation_id,
        request.write_operation_id,
        request.dns_operation_id,
    }


def _logical_target(request):
    return request.target.hostname


def _decision(action, request, reason):
    operation_id = None

    if isinstance(
        request,
        ExternalServiceVerificationRequest,
    ):
        value = getattr(
            request,
            "operation_id",
            None,
        )

        if _valid_identifier(value):
            operation_id = value

    return ExternalServicePolicyDecision(
        action=action,
        operation_id=operation_id,
        reason=reason,
    )


class ExternalServicePolicy:
    """Assess verification requests and supplied evidence."""

    def __init__(
        self,
        *,
        config: ExternalServiceSafetyConfig,
    ):
        if not isinstance(
            config,
            ExternalServiceSafetyConfig,
        ):
            raise ValueError(
                "Invalid external service policy configuration"
            )

        self._config = config
        self._verifier = ExternalServiceVerifier(
            config=config
        )

    def assess_submission(
        self,
        *,
        request: ExternalServiceVerificationRequest,
        existing_requests: (
            tuple[
                ExternalServiceVerificationRequest,
                ...
            ] | None
        ),
    ) -> ExternalServicePolicyDecision:

        def blocked(reason):
            return _decision(
                ExternalServiceAction.BLOCKED,
                request,
                reason,
            )

        try:
            request = _validate_request(request)

            if not _matches_config(
                request,
                self._config,
            ):
                return blocked(
                    "Service configuration mismatch"
                )

            current = datetime.now(timezone.utc)

            if not (
                timedelta(0)
                <= current - request.requested_at
                <= MAX_SUBMISSION_AGE
            ):
                return blocked(
                    "Service verification request is stale"
                )

            if current >= _deadline(request):
                return blocked(
                    "Service verification window expired"
                )

            if type(existing_requests) is not tuple:
                return blocked(
                    "Service operation history is unavailable"
                )

            duplicate = False

            for item in existing_requests:
                previous = _validate_request(item)

                if previous == request:
                    duplicate = True
                    continue

                if (
                    previous.operation_id
                    == request.operation_id
                ):
                    return blocked(
                        "Conflicting service operation identifier"
                    )

                if (
                    previous.event_id == request.event_id
                    or previous.incident_id
                    == request.incident_id
                ):
                    return blocked(
                        "Existing service verification operation"
                    )

                if (
                    _operation_ids(previous)
                    & _operation_ids(request)
                ):
                    return blocked(
                        "Recovery operation identifier reused"
                    )

                if (
                    previous.target.service_id
                    == request.target.service_id
                    or _logical_target(previous)
                    == _logical_target(request)
                ):
                    return blocked(
                        "Existing service target operation "
                        "requires reconciliation"
                    )

            if duplicate:
                return _decision(
                    ExternalServiceAction.DUPLICATE,
                    request,
                    "Identical service verification request",
                )

            return _decision(
                ExternalServiceAction.AUTHORIZATION_REQUIRED,
                request,
                "Trusted internal verification authorization "
                "is required",
            )

        except Exception:
            return blocked(
                "Service submission validation failed"
            )

    def assess_outcome(
        self,
        *,
        request: ExternalServiceVerificationRequest,
        safety: ExternalServiceSafetyResult | None,
        probes: tuple[ExternalServiceProbeResult, ...] | None,
        evidence_reference: str | None = None,
    ) -> ExternalServicePolicyDecision:

        def decide(action, reason):
            return _decision(
                action,
                request,
                reason,
            )

        try:
            request = _validate_request(request)

            if not _matches_config(
                request,
                self._config,
            ):
                return decide(
                    ExternalServiceAction.BLOCKED,
                    "Service configuration mismatch",
                )

            current = datetime.now(timezone.utc)

            if (
                not isinstance(
                    safety,
                    ExternalServiceSafetyResult,
                )
                or safety.status
                is not ExternalServiceSafetyStatus.PASSED
            ):
                return decide(
                    ExternalServiceAction.HOLD,
                    "Service safety assessment is unavailable "
                    "or did not pass",
                )

            if (
                _validate_request(safety.request)
                != request
                or not _aware(safety.checked_at)
                or not request.requested_at
                <= safety.checked_at
                <= current
                or safety.checked_at > _deadline(request)
                or not _valid_identifier(
                    safety.reason,
                    1024,
                )
            ):
                return decide(
                    ExternalServiceAction.RECONCILE_REQUIRED,
                    "Invalid service safety evidence",
                )

            if (
                type(probes) is not tuple
                or len(probes) > MAX_PROBE_COUNT
            ):
                return decide(
                    ExternalServiceAction.RECONCILE_REQUIRED,
                    "Service probe history is unavailable "
                    "or invalid",
                )

            seen_ids = set()
            seen_references = set()
            previous = None
            consecutive_successes = 0

            interval = timedelta(
                seconds=(
                    request.minimum_probe_interval_seconds
                )
            )

            for probe in probes:
                validated = _validate_historical_probe(
                    request=request,
                    probe=probe,
                    expected_provider=(
                        self._config.probe_provider
                    ),
                    current=current,
                )

                if (
                    validated.started_at < safety.checked_at
                    or validated.probe_id in seen_ids
                ):
                    return decide(
                        ExternalServiceAction.RECONCILE_REQUIRED,
                        "Invalid or duplicate probe history",
                    )

                seen_ids.add(validated.probe_id)

                reference = validated.evidence_reference

                if reference is not None:
                    if reference in seen_references:
                        return decide(
                            ExternalServiceAction.RECONCILE_REQUIRED,
                            "Duplicate probe evidence",
                        )

                    seen_references.add(reference)

                if (
                    previous is not None
                    and validated.started_at
                    < previous.checked_at + interval
                ):
                    return decide(
                        ExternalServiceAction.RECONCILE_REQUIRED,
                        "Invalid probe interval",
                    )

                if (
                    validated.observed_origin_id is not None
                    and validated.observed_origin_id
                    != request.target.expected_origin_id
                ) or (
                    validated.observed_recovery_site_id
                    is not None
                    and validated.observed_recovery_site_id
                    != request.target.expected_recovery_site_id
                ):
                    return decide(
                        ExternalServiceAction.HOLD,
                        "Unexpected service origin or recovery site",
                    )

                if validated.successful:
                    consecutive_successes += 1
                else:
                    consecutive_successes = 0

                previous = validated

            if evidence_reference is not None:
                if (
                    not _valid_identifier(
                        evidence_reference,
                        512,
                    )
                    or evidence_reference in seen_references
                ):
                    return decide(
                        ExternalServiceAction.RECONCILE_REQUIRED,
                        "Invalid independent evidence reference",
                    )

            assessed_at = datetime.now(timezone.utc)

            if assessed_at < current:
                return decide(
                    ExternalServiceAction.RECONCILE_REQUIRED,
                    "Service policy clock moved backwards",
                )

            if assessed_at >= _deadline(request):
                return decide(
                    ExternalServiceAction.HOLD,
                    "Service verification window expired",
                )

            if len(probes) >= MAX_PROBE_COUNT:
                if (
                    consecutive_successes
                    < request.required_consecutive_successes
                ):
                    return decide(
                        ExternalServiceAction.HOLD,
                        "Service probe history limit reached",
                    )

            if (
                assessed_at - safety.checked_at
                > MAX_POLICY_SAFETY_AGE
            ):
                return decide(
                    ExternalServiceAction.RECONCILE_REQUIRED,
                    "Current infrastructure safety "
                    "requires revalidation",
                )

            if (
                consecutive_successes
                < request.required_consecutive_successes
            ):
                earliest_start = assessed_at

                if previous is not None:
                    earliest_start = max(
                        assessed_at,
                        previous.checked_at + interval,
                    )

                remaining = (
                    request.required_consecutive_successes
                    - consecutive_successes
                )

                minimum_completion = (
                    earliest_start
                    + (remaining - 1) * interval
                )

                if (
                    minimum_completion >= _deadline(request)
                    or len(probes) + remaining > MAX_PROBE_COUNT
                ):
                    return decide(
                        ExternalServiceAction.HOLD,
                        "Insufficient remaining verification budget",
                    )

                return decide(
                    ExternalServiceAction.RECHECK_REQUIRED,
                    "Additional read-only service evidence "
                    "is required",
                )

            result = self._verifier.verify(
                request=request,
                safety=safety,
                probes=probes,
                evidence_reference=evidence_reference,
            )

            if (
                result.status
                is ExternalServiceVerificationStatus.VERIFIED
                and result.verified is True
            ):
                return decide(
                    ExternalServiceAction.FINALIZATION_CANDIDATE,
                    "Service verification metadata passed; "
                    "trusted finalization is still required",
                )

            if (
                result.status
                is ExternalServiceVerificationStatus.FAILED
            ):
                return decide(
                    ExternalServiceAction.HOLD,
                    "External service verification failed",
                )

            return decide(
                ExternalServiceAction.RECONCILE_REQUIRED,
                "External service evidence remains uncertain",
            )

        except Exception:
            return decide(
                ExternalServiceAction.RECONCILE_REQUIRED,
                "Service outcome validation failed",
            )
