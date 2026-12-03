"""Independent external service verification metadata.

This module evaluates supplied probe evidence only.
It does not execute probes, perform network requests,
modify infrastructure, finalize recovery, or release locks.
"""

from datetime import datetime, timedelta, timezone
from time import monotonic

from app.models.external_service_verification import (
    ExternalServiceProbeResult,
    ExternalServiceVerificationRequest,
    ExternalServiceVerificationResult,
    ExternalServiceVerificationStatus,
)
from app.services.external_service_probe import (
    PROBE_FLAGS,
    MAX_PROBE_RESULT_AGE,
    _validate_request,
    _validate_probe_id,
    _valid_identifier,
    _aware,
    _deadline,
    _matches_config,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyConfig,
    ExternalServiceSafetyResult,
    ExternalServiceSafetyStatus,
)


MAX_VERIFICATION_ASSESSMENT_SECONDS = 30
MAX_FINAL_PROBE_AGE = timedelta(seconds=30)
MAX_PROBE_COUNT = 64

INTERNAL_VERIFIER_ID = (
    "internal:external-service-verification"
)


def _unknown(request, reason):
    current = max(
        datetime.now(timezone.utc),
        request.requested_at,
    )

    return ExternalServiceVerificationResult(
        request=request,
        status=ExternalServiceVerificationStatus.UNKNOWN,
        verifier=INTERNAL_VERIFIER_ID,
        checked_at=current,
        probes=(),
        reason=reason,
    )


def _validate_historical_probe(
    *,
    request,
    probe,
    expected_provider,
    current,
):
    """Validate evidence within its original observation window.

    Historical probes do not need to remain individually
    younger than 30 seconds at aggregate verification time.
    The final probe must satisfy a separate freshness check.
    """

    if not isinstance(
        probe,
        ExternalServiceProbeResult,
    ):
        raise ValueError("Invalid probe evidence")

    if (
        not _valid_identifier(probe.provider)
        or probe.provider != expected_provider
    ):
        raise ValueError("Unexpected probe provider")

    _validate_probe_id(probe.probe_id)

    if not _valid_identifier(probe.reason, 1024):
        raise ValueError("Invalid probe reason")

    for name in PROBE_FLAGS:
        if type(getattr(probe, name)) is not bool:
            raise ValueError(
                "Invalid probe confirmation flag"
            )

    if (
        probe.http_status is not None
        and type(probe.http_status) is not int
    ):
        raise ValueError("Invalid HTTP status")

    for value in (
        probe.observed_recovery_site_id,
        probe.observed_origin_id,
    ):
        if (
            value is not None
            and not _valid_identifier(value)
        ):
            raise ValueError(
                "Invalid observed service identity"
            )

    if (
        probe.evidence_reference is not None
        and not _valid_identifier(
            probe.evidence_reference,
            512,
        )
    ):
        raise ValueError("Invalid evidence reference")

    if (
        not _aware(probe.started_at)
        or not _aware(probe.checked_at)
    ):
        raise ValueError("Invalid probe timestamps")

    if _validate_request(probe.request) != request:
        raise ValueError("Probe request mismatch")

    validated = ExternalServiceProbeResult.model_validate(
        probe.model_dump()
    )

    if not (
        request.requested_at
        <= validated.started_at
        <= validated.checked_at
        <= current
    ):
        raise ValueError("Invalid probe timestamp ordering")

    if validated.checked_at > _deadline(request):
        raise ValueError("Probe exceeded verification window")

    if (
        validated.checked_at - validated.started_at
        > MAX_PROBE_RESULT_AGE
    ):
        raise ValueError("Probe exceeded duration limit")

    if validated.successful:
        if (
            not _valid_identifier(
                validated.evidence_reference,
                512,
            )
            or validated.http_status
            != request.target.expected_http_status
            or validated.observed_recovery_site_id
            != request.target.expected_recovery_site_id
            or (
                not request.target.service_health_only
                and validated.observed_origin_id
                != request.target.expected_origin_id
            )
        ):
            raise ValueError(
                "Probe success evidence mismatch"
            )

    return validated


class ExternalServiceVerifier:
    """Evaluate a supplied sequence of external probe results."""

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
                "Invalid external service verifier configuration"
            )

        identities = (
            config.probe_provider,
            config.service_verifier,
            config.observation_provider,
            config.dns_executor,
            config.dns_verifier,
            config.dns_config.observation_provider,
            config.dns_config.write_executor,
            config.dns_config.write_verifier,
        )

        if any(
            not _valid_identifier(identity)
            or identity.startswith("internal:")
            for identity in identities
        ):
            raise ValueError("Invalid provider identity")

        if len(set(identities)) != len(identities):
            raise ValueError(
                "Provider identities must differ"
            )

        self._config = config

    def verify(
        self,
        *,
        request: ExternalServiceVerificationRequest,
        safety: ExternalServiceSafetyResult | None,
        probes: tuple[ExternalServiceProbeResult, ...] | None,
        evidence_reference: str | None = None,
    ) -> ExternalServiceVerificationResult:

        request = _validate_request(request)

        def unknown(reason):
            return _unknown(request, reason)

        try:
            started_at = datetime.now(timezone.utc)
            started_monotonic = monotonic()

            config = self._config

            if not _matches_config(request, config):
                return unknown(
                    "Service verification configuration mismatch"
                )

            if not isinstance(
                safety,
                ExternalServiceSafetyResult,
            ):
                return unknown(
                    "Service safety evidence is unavailable"
                )

            if (
                safety.status
                is not ExternalServiceSafetyStatus.PASSED
            ):
                return unknown(
                    "Service safety assessment did not pass"
                )

            if _validate_request(safety.request) != request:
                return unknown(
                    "Service safety request identity mismatch"
                )

            if (
                not _aware(safety.checked_at)
                or not request.requested_at
                <= safety.checked_at
                <= started_at
                or safety.checked_at > _deadline(request)
            ):
                return unknown(
                    "Invalid service safety timestamp"
                )

            if not _valid_identifier(
                safety.reason,
                1024,
            ):
                return unknown(
                    "Invalid service safety metadata"
                )

            if (
                type(probes) is not tuple
                or not probes
                or len(probes) > MAX_PROBE_COUNT
            ):
                return unknown(
                    "Service probe evidence is unavailable"
                )

            validated_probes = []
            seen_ids = set()
            seen_references = set()

            previous = None
            consecutive_successes = 0

            interval = timedelta(
                seconds=request.minimum_probe_interval_seconds
            )

            for probe in probes:
                validated = _validate_historical_probe(
                    request=request,
                    probe=probe,
                    expected_provider=config.probe_provider,
                    current=started_at,
                )

                if validated.started_at < safety.checked_at:
                    return unknown(
                        "Probe predates safety assessment"
                    )

                if validated.probe_id in seen_ids:
                    return unknown(
                        "Duplicate service probe identifier"
                    )

                seen_ids.add(validated.probe_id)

                reference = validated.evidence_reference

                if reference is not None:
                    if reference in seen_references:
                        return unknown(
                            "Duplicate service probe evidence"
                        )

                    seen_references.add(reference)

                if previous is not None:
                    earliest_start = (
                        previous.checked_at + interval
                    )

                    if validated.started_at < earliest_start:
                        return unknown(
                            "Service probe interval is too short"
                        )

                if validated.successful:
                    consecutive_successes += 1
                else:
                    consecutive_successes = 0

                validated_probes.append(validated)
                previous = validated

            current = datetime.now(timezone.utc)

            elapsed = (
                monotonic() - started_monotonic
            )

            if (
                current < started_at
                or not 0 <= elapsed
                <= MAX_VERIFICATION_ASSESSMENT_SECONDS
            ):
                return unknown(
                    "Service verification exceeded time limits"
                )

            last_probe = validated_probes[-1]

            if not (
                timedelta(0)
                <= current - last_probe.checked_at
                <= MAX_FINAL_PROBE_AGE
            ):
                return unknown(
                    "Final service probe evidence is stale"
                )

            if current > _deadline(request):
                if (
                    consecutive_successes
                    >= request.required_consecutive_successes
                ):
                    return unknown(
                        "Successful evidence was not verified "
                        "within the permitted window"
                    )

                return ExternalServiceVerificationResult(
                    request=request,
                    status=(
                        ExternalServiceVerificationStatus.FAILED
                    ),
                    verifier=config.service_verifier,
                    checked_at=current,
                    probes=tuple(validated_probes),
                    reason=(
                        "Required consecutive successful probes "
                        "were not established within the window"
                    ),
                )

            if (
                consecutive_successes
                < request.required_consecutive_successes
            ):
                return unknown(
                    "Insufficient consecutive successful probes"
                )

            if (
                not _valid_identifier(
                    evidence_reference,
                    512,
                )
                or evidence_reference in seen_references
            ):
                return unknown(
                    "Independent verification evidence "
                    "is unavailable"
                )

            return ExternalServiceVerificationResult(
                request=request,
                status=(
                    ExternalServiceVerificationStatus.VERIFIED
                ),
                verifier=config.service_verifier,
                checked_at=current,
                probes=tuple(validated_probes),
                reason=(
                    "External service verification metadata "
                    "passed; recovery finalization is not "
                    "authorized"
                ),
                evidence_reference=evidence_reference,
            )

        except Exception:
            return unknown(
                "External service evidence validation failed"
            )
