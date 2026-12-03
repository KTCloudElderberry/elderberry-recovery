"""Fail-closed external service probe interface.

This module validates requests and probe metadata.
It does not perform DNS resolution, HTTP requests,
infrastructure mutations, or recovery finalization.
"""

from datetime import datetime, timedelta, timezone
from typing import Protocol

from app.models.external_service_verification import (
    ExternalServiceProbeResult,
    ExternalServiceTarget,
    ExternalServiceVerificationRequest,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyConfig,
    ExternalServiceSafetyResult,
    ExternalServiceSafetyStatus,
)


MAX_PROBE_AUTHORIZATION_AGE = timedelta(seconds=30)
MAX_PROBE_RESULT_AGE = timedelta(seconds=30)

INTERNAL_PROBE_PROVIDER = (
    "internal:external-service-probe"
)

PROBE_FLAGS = (
    "dns_resolution_confirmed",
    "recovery_ingress_confirmed",
    "tls_certificate_confirmed",
    "tls_hostname_confirmed",
    "application_health_confirmed",
    "origin_identity_confirmed",
    "fresh_response_confirmed",
    "redirect_free_confirmed",
)


class ExternalServiceProbeBackend(Protocol):
    """Interface for a future trusted external probe."""

    def probe(
        self,
        *,
        request: ExternalServiceVerificationRequest,
        probe_id: str,
    ) -> ExternalServiceProbeResult:
        ...


def _valid_identifier(value, limit=128):
    return (
        isinstance(value, str)
        and bool(value)
        and len(value) <= limit
        and value == value.strip()
        and not any(
            ord(character) < 32
            or ord(character) == 127
            for character in value
        )
    )


def _aware(value):
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() is not None
    )


def _fresh(value, current, maximum_age):
    return (
        _aware(value)
        and _aware(current)
        and timedelta(0)
        <= current - value
        <= maximum_age
    )


def _deadline(request):
    return (
        request.requested_at
        + timedelta(
            seconds=request.verification_window_seconds
        )
    )


def _validate_request(request):
    if not isinstance(
        request,
        ExternalServiceVerificationRequest,
    ):
        raise ValueError("Invalid service probe request")

    if not isinstance(
        request.target,
        ExternalServiceTarget,
    ):
        raise ValueError("Invalid service target")

    if type(request.target.cloudflare_proxied) is not bool:
        raise ValueError("Invalid proxy setting")

    for value in (
        request.target.expected_http_status,
        request.required_consecutive_successes,
        request.minimum_probe_interval_seconds,
        request.verification_window_seconds,
    ):
        if type(value) is not int:
            raise ValueError("Invalid probe configuration")

    if not _aware(request.requested_at):
        raise ValueError("Invalid request timestamp")

    validated = (
        ExternalServiceVerificationRequest.model_validate(
            request.model_dump()
        )
    )

    if validated.requested_at > datetime.now(timezone.utc):
        raise ValueError("Future service probe request")

    return validated


def _validate_probe_id(probe_id):
    if (
        not _valid_identifier(probe_id)
        or probe_id.startswith("internal:")
    ):
        raise ValueError("Invalid probe identifier")

    return probe_id


def _matches_config(request, config):
    return (
        request.target == config.target
        and request.required_consecutive_successes
        == config.required_consecutive_successes
        and request.minimum_probe_interval_seconds
        == config.minimum_probe_interval_seconds
        and request.verification_window_seconds
        == config.verification_window_seconds
    )


def _blocked_result(request, probe_id, reason):
    """Return non-success metadata, never fabricated evidence."""

    current = datetime.now(timezone.utc)

    if current < request.requested_at:
        raise ValueError("Probe clock moved backwards")

    if current > _deadline(request):
        raise ValueError("Service probe window expired")

    return ExternalServiceProbeResult(
        request=request,
        probe_id=probe_id,
        provider=INTERNAL_PROBE_PROVIDER,
        started_at=current,
        checked_at=current,
        reason=reason,
    )


class ExternalServiceProbe:
    """Prepare a probe without authorizing network access."""

    def __init__(
        self,
        *,
        config: ExternalServiceSafetyConfig,
        backend: ExternalServiceProbeBackend | None = None,
    ):
        if not isinstance(
            config,
            ExternalServiceSafetyConfig,
        ):
            raise ValueError("Invalid service probe configuration")

        if (
            not _valid_identifier(config.probe_provider)
            or config.probe_provider.startswith("internal:")
        ):
            raise ValueError("Invalid probe provider identity")

        self._config = config
        self._backend = backend

    def execute(
        self,
        *,
        request: ExternalServiceVerificationRequest,
        probe_id: str,
        safety: ExternalServiceSafetyResult | None,
    ) -> ExternalServiceProbeResult:

        request = _validate_request(request)
        probe_id = _validate_probe_id(probe_id)

        def blocked(reason):
            return _blocked_result(
                request,
                probe_id,
                reason,
            )

        current = datetime.now(timezone.utc)

        if current > _deadline(request):
            raise ValueError("Service probe window expired")

        if not _matches_config(request, self._config):
            return blocked(
                "Service probe configuration mismatch"
            )

        if not isinstance(
            safety,
            ExternalServiceSafetyResult,
        ):
            return blocked(
                "Service safety evidence is unavailable"
            )

        if safety.status is not ExternalServiceSafetyStatus.PASSED:
            return blocked(
                "Service safety assessment did not pass"
            )

        try:
            safety_request = _validate_request(
                safety.request
            )

            if safety_request != request:
                return blocked(
                    "Service safety request identity mismatch"
                )

            if (
                not _fresh(
                    safety.checked_at,
                    current,
                    MAX_PROBE_AUTHORIZATION_AGE,
                )
                or safety.checked_at < request.requested_at
            ):
                return blocked(
                    "Service safety evidence is stale or invalid"
                )

            if not _valid_identifier(safety.reason, 1024):
                return blocked(
                    "Invalid service safety evidence"
                )

            if self._backend is None:
                return blocked(
                    "Internal service probe backend is unavailable"
                )

        except Exception:
            return blocked(
                "Service probe preparation failed"
            )

        # A PASSED safety result is metadata, not authority.
        # Never invoke the backend before trusted execution
        # authorization and runtime context checks exist.

        return blocked(
            "Trusted external service probe authorization "
            "is not implemented"
        )



    def execute_authorized(
        self,
        *,
        request,
        authorization,
        eligibility,
        interlock,
    ):
        from app.core.external_service_probe_authorization import (
            ExternalServiceProbeAuthorization,
        )
        from app.services.external_service_health_probe import (
            ExternalServiceHealthProbe,
        )

        if type(authorization) is not ExternalServiceProbeAuthorization:
            raise PermissionError("Invalid probe authorization")

        if authorization._request != request:
            raise PermissionError("Authorization request mismatch")

        if type(self._backend) is not ExternalServiceHealthProbe:
            raise PermissionError("Trusted health backend required")

        if not request.target.service_health_only:
            raise PermissionError("Service-health policy required")

        if not _matches_config(request, self._config):
            raise PermissionError("Probe configuration mismatch")

        if self._backend._provider_id != self._config.probe_provider:
            raise PermissionError("Probe provider mismatch")

        if not callable(interlock):
            raise PermissionError("Persistent interlock required")

        try:
            interlock()

            safety = authorization.consume(
                eligibility=eligibility,
            )

            request = _validate_request(request)
            probe_id = _validate_probe_id(eligibility.probe_id)

            if (
                type(safety) is not ExternalServiceSafetyResult
                or safety.status is not ExternalServiceSafetyStatus.PASSED
                or safety.request != request
            ):
                raise PermissionError("Invalid consumed safety evidence")

            interlock()

            current = datetime.now(timezone.utc)

            if (
                not _fresh(
                    safety.checked_at,
                    current,
                    MAX_PROBE_AUTHORIZATION_AGE,
                )
                or safety.checked_at < request.requested_at
                or current >= _deadline(request)
            ):
                raise PermissionError("Probe authorization expired")

            authorization._assert_dispatch()

            result = self._backend.probe(
                request=request,
                probe_id=probe_id,
            )

            result = validate_external_service_probe_result(
                request=request,
                probe_id=probe_id,
                result=result,
                expected_provider=self._config.probe_provider,
            )

            interlock()
            authorization._assert_dispatch()

            return authorization.record_result(
                eligibility=eligibility,
                result=result,
            )

        except BaseException:
            authorization.close()
            raise


def validate_external_service_probe_result(
    *,
    request: ExternalServiceVerificationRequest,
    probe_id: str,
    result: ExternalServiceProbeResult | None,
    expected_provider: str,
) -> ExternalServiceProbeResult:
    """Validate metadata without authorizing completion.

    Invalid evidence becomes an internal non-success result.
    Expired requests raise ValueError because a new probe
    result cannot truthfully be recorded inside that window.
    """

    request = _validate_request(request)
    probe_id = _validate_probe_id(probe_id)

    def blocked(reason):
        return _blocked_result(
            request,
            probe_id,
            reason,
        )

    current = datetime.now(timezone.utc)

    if current > _deadline(request):
        raise ValueError("Service probe window expired")

    try:
        if (
            not _valid_identifier(expected_provider)
            or expected_provider.startswith("internal:")
        ):
            return blocked(
                "Invalid expected probe provider"
            )

        if not isinstance(
            result,
            ExternalServiceProbeResult,
        ):
            return blocked(
                "Service probe evidence is unavailable"
            )

        if (
            not _valid_identifier(result.provider)
            or not _valid_identifier(result.probe_id)
            or not _valid_identifier(result.reason, 1024)
        ):
            return blocked(
                "Invalid service probe metadata"
            )

        if (
            result.provider != expected_provider
            or result.probe_id != probe_id
        ):
            return blocked(
                "Service probe identity mismatch"
            )

        for name in PROBE_FLAGS:
            if type(getattr(result, name)) is not bool:
                return blocked(
                    "Invalid service probe confirmation flag"
                )

        if (
            result.http_status is not None
            and type(result.http_status) is not int
        ):
            return blocked(
                "Invalid HTTP response status"
            )

        for value in (
            result.observed_recovery_site_id,
            result.observed_origin_id,
        ):
            if (
                value is not None
                and not _valid_identifier(value)
            ):
                return blocked(
                    "Invalid observed service identity"
                )

        if (
            result.evidence_reference is not None
            and not _valid_identifier(
                result.evidence_reference,
                512,
            )
        ):
            return blocked(
                "Invalid service evidence reference"
            )

        if (
            not _aware(result.started_at)
            or not _aware(result.checked_at)
        ):
            return blocked(
                "Invalid service probe timestamp"
            )

        result_request = _validate_request(
            result.request
        )

        if result_request != request:
            return blocked(
                "Service probe request identity mismatch"
            )

        validated = ExternalServiceProbeResult.model_validate(
            result.model_dump()
        )

        current = datetime.now(timezone.utc)

        if not (
            request.requested_at
            <= validated.started_at
            <= validated.checked_at
            <= current
            <= _deadline(request)
        ):
            return blocked(
                "Service probe timestamp ordering is invalid"
            )

        if not _fresh(
            validated.checked_at,
            current,
            MAX_PROBE_RESULT_AGE,
        ):
            return blocked(
                "Service probe evidence is stale"
            )

        if (
            validated.checked_at - validated.started_at
            > MAX_PROBE_RESULT_AGE
        ):
            return blocked(
                "Service probe exceeded duration limit"
            )

        if validated.successful:
            required_flags = PROBE_FLAGS

            if request.target.service_health_only:
                required_flags = tuple(
                    name for name in PROBE_FLAGS
                    if name not in (
                        "origin_identity_confirmed",
                        "fresh_response_confirmed",
                    )
                )

            if not all(
                getattr(validated, name) is True
                for name in required_flags
            ):
                return blocked(
                    "Incomplete service probe confirmations"
                )

            if (
                validated.http_status
                != request.target.expected_http_status
                or validated.observed_recovery_site_id
                != request.target.expected_recovery_site_id
                or (
                    not request.target.service_health_only
                    and validated.observed_origin_id
                    != request.target.expected_origin_id
                )
                or not _valid_identifier(
                    validated.evidence_reference,
                    512,
                )
            ):
                return blocked(
                    "Service probe success evidence mismatch"
                )

        return validated

    except Exception:
        return blocked(
            "Service probe evidence validation failed"
        )
