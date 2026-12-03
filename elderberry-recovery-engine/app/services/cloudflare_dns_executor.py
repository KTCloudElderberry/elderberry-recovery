"""Fail-closed Cloudflare DNS execution interface.

Actual DNS mutations remain disabled until trusted
execution authorization and durable operation tracking
are implemented.

No Cloudflare API calls are performed by this module.
"""

from datetime import datetime, timedelta, timezone
from typing import Protocol

from app.models.cloudflare_dns import (
    CloudflareDNSRequest,
    CloudflareDNSExecutionResult,
    CloudflareDNSExecutionStatus,
    DNSRecordSnapshot,
)
from app.services.cloudflare_dns_safety import (
    CloudflareDNSSafetyConfig,
    CloudflareDNSSafetyResult,
    CloudflareDNSSafetyStatus,
)


MAX_DNS_EXECUTION_AGE = timedelta(seconds=30)

INTERNAL_EXECUTOR_ID = "internal:cloudflare-dns-validation"


class CloudflareDNSBackend(Protocol):
    """Future internal DNS mutation backend contract."""

    def submit(
        self,
        request: CloudflareDNSRequest,
    ) -> CloudflareDNSExecutionResult:
        ...


def _valid_identifier(value, limit=128):
    return (
        type(value) is str
        and bool(value)
        and value == value.strip()
        and len(value) <= limit
    )


def _aware(value):
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() is not None
    )


def _is_fresh(timestamp, current):
    return (
        _aware(timestamp)
        and _aware(current)
        and timedelta(0)
        <= current - timestamp
        <= MAX_DNS_EXECUTION_AGE
    )


def _validate_request(request):
    if not isinstance(
        request,
        CloudflareDNSRequest,
    ):
        raise ValueError("Invalid DNS request")

    validated = CloudflareDNSRequest.model_validate(
        request.model_dump()
    )

    if not _aware(validated.requested_at):
        raise ValueError("Invalid request timestamp")

    if validated.requested_at > datetime.now(
        timezone.utc
    ):
        raise ValueError("Future-dated DNS request")

    return validated


def _failed(request, executor, reason):
    current = datetime.now(timezone.utc)

    if current < request.requested_at:
        raise ValueError("Invalid execution clock")

    return CloudflareDNSExecutionResult(
        request=request,
        status=CloudflareDNSExecutionStatus.FAILED,
        executor=executor,
        completed_at=current,
        reason=reason,
        observed_record=None,
        api_success_confirmed=False,
        update_confirmed=False,
        evidence_reference=None,
    )


def _unknown(request, reason):
    current = max(
        datetime.now(timezone.utc),
        request.requested_at,
    )

    return CloudflareDNSExecutionResult(
        request=request,
        status=CloudflareDNSExecutionStatus.UNKNOWN,
        executor=INTERNAL_EXECUTOR_ID,
        completed_at=current,
        reason=reason,
        observed_record=None,
        api_success_confirmed=False,
        update_confirmed=False,
        evidence_reference=None,
    )


class CloudflareDNSExecutor:
    """Validate DNS execution preparation without mutation."""

    def __init__(
        self,
        *,
        config: CloudflareDNSSafetyConfig,
        executor_id: str,
        backend: CloudflareDNSBackend | None = None,
    ):
        if not isinstance(
            config,
            CloudflareDNSSafetyConfig,
        ):
            raise ValueError(
                "Invalid DNS safety configuration"
            )

        if (
            not _valid_identifier(executor_id)
            or executor_id.startswith("internal:")
        ):
            raise ValueError(
                "Invalid DNS executor identity"
            )

        if executor_id in {
            config.observation_provider,
            config.write_executor,
            config.write_verifier,
        }:
            raise ValueError(
                "DNS executor identity must be independent"
            )

        self._config = config
        self._executor_id = executor_id
        self._backend = backend

    def execute(
        self,
        *,
        request: CloudflareDNSRequest,
        safety: CloudflareDNSSafetyResult | None,
    ) -> CloudflareDNSExecutionResult:
        request = _validate_request(request)

        def failed(reason):
            return _failed(
                request,
                self._executor_id,
                reason,
            )

        try:
            current = datetime.now(timezone.utc)

            if not _is_fresh(
                request.requested_at,
                current,
            ):
                return failed(
                    "DNS request is stale or future-dated"
                )

            config = self._config

            if (
                request.zone_name != config.zone_name
                or request.previous_record
                != config.previous_record
                or request.desired_record
                != config.desired_record
            ):
                return failed(
                    "DNS target does not match configuration"
                )

            if not isinstance(
                safety,
                CloudflareDNSSafetyResult,
            ):
                return failed(
                    "DNS safety result is unavailable"
                )

            if (
                safety.status
                is not CloudflareDNSSafetyStatus.PASSED
            ):
                return failed(
                    "DNS safety assessment did not pass"
                )

            if not isinstance(
                safety.request,
                CloudflareDNSRequest,
            ):
                return failed(
                    "Invalid DNS safety request"
                )

            safety_request = (
                CloudflareDNSRequest.model_validate(
                    safety.request.model_dump()
                )
            )

            if safety_request != request:
                return failed(
                    "DNS safety request identity mismatch"
                )

            if (
                not _is_fresh(
                    safety.checked_at,
                    current,
                )
                or safety.checked_at
                < request.requested_at
            ):
                return failed(
                    "DNS safety result is stale or inconsistent"
                )

            if not _valid_identifier(
                safety.reason,
                1024,
            ):
                return failed(
                    "Invalid DNS safety reason"
                )

            if self._backend is None:
                return failed(
                    "Internal DNS backend is unavailable"
                )

            # Intentionally fail closed.
            #
            # A PASSED safety result is metadata only.
            # It is not a trusted execution authorization.
            #
            # Do not invoke the backend until atomic
            # authorization, durable operation tracking,
            # and immediate revalidation are implemented.

            return failed(
                "Trusted Cloudflare DNS execution "
                "authorization is not implemented"
            )

        except Exception:
            return failed(
                "Cloudflare DNS execution preparation failed"
            )


def validate_cloudflare_dns_execution_result(
    *,
    request: CloudflareDNSRequest,
    result: CloudflareDNSExecutionResult | None,
    expected_executor: str,
) -> CloudflareDNSExecutionResult:
    """Validate execution metadata without external access."""

    request = _validate_request(request)

    def unknown(reason):
        return _unknown(request, reason)

    try:
        current = datetime.now(timezone.utc)

        if (
            not _valid_identifier(expected_executor)
            or expected_executor.startswith("internal:")
        ):
            return unknown(
                "Invalid expected DNS executor identity"
            )

        if not _is_fresh(
            request.requested_at,
            current,
        ):
            return unknown(
                "DNS execution request is stale"
            )

        if not isinstance(
            result,
            CloudflareDNSExecutionResult,
        ):
            return unknown(
                "DNS execution result is unavailable"
            )

        if not isinstance(
            result.status,
            CloudflareDNSExecutionStatus,
        ):
            return unknown(
                "Invalid DNS execution status"
            )

        if any(
            type(value) is not bool
            for value in (
                result.api_success_confirmed,
                result.update_confirmed,
            )
        ):
            return unknown(
                "Invalid DNS execution confirmation flags"
            )

        if not isinstance(
            result.request,
            CloudflareDNSRequest,
        ):
            return unknown(
                "Invalid execution request identity"
            )

        if result.observed_record is not None:
            if not isinstance(
                result.observed_record,
                DNSRecordSnapshot,
            ):
                return unknown(
                    "Invalid observed DNS record"
                )

            if type(
                result.observed_record.proxied
            ) is not bool:
                return unknown(
                    "Invalid DNS proxy confirmation"
                )

        validated = (
            CloudflareDNSExecutionResult.model_validate(
                result.model_dump()
            )
        )

        if validated.request != request:
            return unknown(
                "DNS execution request mismatch"
            )

        if validated.executor != expected_executor:
            return unknown(
                "DNS execution provider mismatch"
            )

        if (
            not _is_fresh(
                validated.completed_at,
                current,
            )
            or validated.completed_at
            < request.requested_at
        ):
            return unknown(
                "DNS execution timestamp is inconsistent"
            )

        if (
            validated.status
            is CloudflareDNSExecutionStatus.UPDATED
        ):
            if (
                validated.api_success_confirmed
                is not True
                or validated.update_confirmed
                is not True
                or validated.observed_record
                != request.desired_record
                or not _valid_identifier(
                    validated.evidence_reference,
                    512,
                )
            ):
                return unknown(
                    "Incomplete DNS update evidence"
                )

        elif validated.update_confirmed:
            return unknown(
                "Inconsistent DNS update confirmation"
            )

        return validated

    except Exception:
        return unknown(
            "Cloudflare DNS execution validation failed"
        )
