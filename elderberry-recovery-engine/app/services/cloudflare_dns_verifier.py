"""Independent Cloudflare DNS verification interface.

This module validates supplied DNS readback metadata.

It does not perform network requests, modify DNS,
verify public DNS propagation, authorize recovery
execution, or release recovery locks.
"""

from datetime import datetime, timedelta, timezone
from typing import Protocol

from app.models.cloudflare_dns import (
    CloudflareDNSRequest,
    CloudflareDNSExecutionResult,
    CloudflareDNSExecutionStatus,
    CloudflareDNSVerificationResult,
    CloudflareDNSVerificationStatus,
    DNSRecordSnapshot,
    DNSRecordType,
)
from app.services.cloudflare_dns_safety import (
    CloudflareDNSSafetyConfig,
)
from app.services.cloudflare_dns_executor import (
    validate_cloudflare_dns_execution_result,
)


MAX_DNS_VERIFICATION_AGE = timedelta(seconds=30)

INTERNAL_VERIFIER_ID = (
    "internal:cloudflare-dns-verification"
)


class CloudflareDNSVerificationBackend(Protocol):
    """Future independent DNS readback backend contract."""

    def observe(
        self,
        request: CloudflareDNSRequest,
    ) -> CloudflareDNSVerificationResult:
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
        <= MAX_DNS_VERIFICATION_AGE
    )


def _valid_snapshot(value):
    return (
        isinstance(value, DNSRecordSnapshot)
        and isinstance(value.record_type, DNSRecordType)
        and type(value.proxied) is bool
        and type(value.ttl) is int
    )


def _validate_request(request):
    if not isinstance(
        request,
        CloudflareDNSRequest,
    ):
        raise ValueError("Invalid DNS request")

    if not (
        _valid_snapshot(request.previous_record)
        and _valid_snapshot(request.desired_record)
    ):
        raise ValueError("Invalid DNS record snapshot")

    validated = CloudflareDNSRequest.model_validate(
        request.model_dump()
    )

    if not _aware(validated.requested_at):
        raise ValueError("Invalid DNS request timestamp")

    if validated.requested_at > datetime.now(
        timezone.utc
    ):
        raise ValueError("Future-dated DNS request")

    return validated


class CloudflareDNSVerifier:
    """Validate independent DNS configuration evidence."""

    def __init__(
        self,
        *,
        config: CloudflareDNSSafetyConfig,
        expected_executor: str,
        expected_verifier: str,
    ):
        if not isinstance(
            config,
            CloudflareDNSSafetyConfig,
        ):
            raise ValueError(
                "Invalid DNS safety configuration"
            )

        for identity in (
            expected_executor,
            expected_verifier,
        ):
            if (
                not _valid_identifier(identity)
                or identity.startswith("internal:")
            ):
                raise ValueError(
                    "Invalid DNS provider identity"
                )

        if expected_executor == expected_verifier:
            raise ValueError(
                "DNS verifier must differ from executor"
            )

        if expected_executor in {
            config.observation_provider,
            config.write_executor,
            config.write_verifier,
        }:
            raise ValueError(
                "DNS executor identity must be independent"
            )

        if expected_verifier in {
            config.observation_provider,
            config.write_executor,
            config.write_verifier,
        }:
            raise ValueError(
                "DNS verifier identity must be independent"
            )

        self._config = config
        self._expected_executor = expected_executor
        self._expected_verifier = expected_verifier

    @staticmethod
    def _unknown(
        request: CloudflareDNSRequest,
        reason: str,
    ) -> CloudflareDNSVerificationResult:
        current = max(
            datetime.now(timezone.utc),
            request.requested_at,
        )

        return CloudflareDNSVerificationResult(
            request=request,
            status=CloudflareDNSVerificationStatus.UNKNOWN,
            verifier=INTERNAL_VERIFIER_ID,
            checked_at=current,
            reason=reason,
            observed_record=None,
            independent_query_confirmed=False,
            record_identity_confirmed=False,
            desired_record_confirmed=False,
            evidence_reference=None,
        )

    def verify(
        self,
        *,
        request: CloudflareDNSRequest,
        execution: CloudflareDNSExecutionResult | None,
        observation: CloudflareDNSVerificationResult | None,
    ) -> CloudflareDNSVerificationResult:
        request = _validate_request(request)

        def unknown(reason):
            return self._unknown(request, reason)

        try:
            started_at = datetime.now(timezone.utc)

            if not _is_fresh(
                request.requested_at,
                started_at,
            ):
                return unknown(
                    "DNS verification request is stale"
                )

            config = self._config

            if (
                request.zone_name != config.zone_name
                or request.previous_record
                != config.previous_record
                or request.desired_record
                != config.desired_record
            ):
                return unknown(
                    "DNS target does not match configuration"
                )

            validated_execution = (
                validate_cloudflare_dns_execution_result(
                    request=request,
                    result=execution,
                    expected_executor=self._expected_executor,
                )
            )

            if (
                validated_execution.status
                is not CloudflareDNSExecutionStatus.UPDATED
            ):
                return unknown(
                    "Confirmed DNS update is unavailable"
                )

            if not isinstance(
                observation,
                CloudflareDNSVerificationResult,
            ):
                return unknown(
                    "Independent DNS observation is unavailable"
                )

            if not isinstance(
                observation.status,
                CloudflareDNSVerificationStatus,
            ):
                return unknown(
                    "Invalid DNS verification status"
                )

            if any(
                type(value) is not bool
                for value in (
                    observation.independent_query_confirmed,
                    observation.record_identity_confirmed,
                    observation.desired_record_confirmed,
                )
            ):
                return unknown(
                    "Invalid DNS verification flags"
                )

            if not isinstance(
                observation.request,
                CloudflareDNSRequest,
            ):
                return unknown(
                    "Invalid observation request identity"
                )

            if not (
                _valid_snapshot(
                    observation.request.previous_record
                )
                and _valid_snapshot(
                    observation.request.desired_record
                )
            ):
                return unknown(
                    "Invalid observation request snapshots"
                )

            if not _valid_identifier(
                observation.verifier
            ):
                return unknown(
                    "Invalid DNS verifier identity"
                )

            if observation.observed_record is not None:
                if not _valid_snapshot(
                    observation.observed_record
                ):
                    return unknown(
                        "Invalid observed DNS record"
                    )

            validated = (
                CloudflareDNSVerificationResult.model_validate(
                    observation.model_dump()
                )
            )

            if validated.request != request:
                return unknown(
                    "DNS observation request mismatch"
                )

            if (
                validated.verifier
                != self._expected_verifier
                or validated.verifier
                == validated_execution.executor
            ):
                return unknown(
                    "Independent verifier identity mismatch"
                )

            current = datetime.now(timezone.utc)

            if current < started_at:
                return unknown(
                    "Verification clock moved backwards"
                )

            if (
                not _is_fresh(
                    request.requested_at,
                    current,
                )
                or not _is_fresh(
                    validated_execution.completed_at,
                    current,
                )
                or not _is_fresh(
                    validated.checked_at,
                    current,
                )
                or validated.checked_at
                < validated_execution.completed_at
            ):
                return unknown(
                    "DNS observation timestamp is inconsistent"
                )

            if (
                not _valid_identifier(
                    validated.evidence_reference,
                    512,
                )
                or validated.evidence_reference
                == validated_execution.evidence_reference
            ):
                return unknown(
                    "Independent DNS evidence is unavailable"
                )

            if (
                validated.independent_query_confirmed
                is not True
            ):
                return unknown(
                    "Independent DNS query was not confirmed"
                )

            observed = validated.observed_record
            desired = request.desired_record

            if observed is None:
                return unknown(
                    "Observed DNS record is unavailable"
                )

            identity_fields = (
                "zone_id",
                "record_id",
                "name",
                "record_type",
            )

            if any(
                getattr(observed, field)
                != getattr(desired, field)
                for field in identity_fields
            ):
                return unknown(
                    "Observed DNS record identity mismatch"
                )

            if (
                validated.record_identity_confirmed
                is not True
            ):
                return unknown(
                    "DNS record identity was not confirmed"
                )

            if (
                validated.status
                is CloudflareDNSVerificationStatus.NOT_VERIFIED
            ):
                if (
                    observed == desired
                    or validated.desired_record_confirmed
                ):
                    return unknown(
                        "Inconsistent negative DNS evidence"
                    )

                # A confirmed mismatch is not permission
                # to retry or restore the previous record.
                return validated

            if (
                validated.status
                is not CloudflareDNSVerificationStatus.VERIFIED
            ):
                return unknown(
                    "DNS verification remains inconclusive"
                )

            if (
                validated.independent_query_confirmed
                is not True
                or validated.record_identity_confirmed
                is not True
                or validated.desired_record_confirmed
                is not True
                or observed != desired
            ):
                return unknown(
                    "Incomplete DNS verification evidence"
                )

            # VERIFIED means configuration evidence passed.
            # It does not prove DNS propagation, origin
            # routing, external service health, or recovery
            # completion.
            return validated

        except Exception:
            return unknown(
                "Cloudflare DNS verification failed"
            )
