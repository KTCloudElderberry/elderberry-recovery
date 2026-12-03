"""Fail-closed safety checks for external service verification.

This module validates metadata only. It does not perform network
requests, modify recovery state, release locks, or authorize
recovery completion.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from time import monotonic
from typing import Callable

from app.models.cloudflare_dns import (
    CloudflareDNSExecutionResult,
    CloudflareDNSExecutionStatus,
    CloudflareDNSRequest,
    CloudflareDNSVerificationResult,
    CloudflareDNSVerificationStatus,
    DNSRecordSnapshot,
    DNSRecordType,
)
from app.models.external_service_verification import (
    ExternalServiceTarget,
    ExternalServiceVerificationRequest,
)
from app.services.cloudflare_dns_safety import (
    CloudflareDNSSafetyConfig,
)
from app.services.cloudflare_dns_verifier import (
    CloudflareDNSVerifier,
)
from app.services.postgres_write_safety import (
    PostgresWriteExecutionContext,
)


MAX_EXTERNAL_SAFETY_AGE = timedelta(seconds=30)


class ExternalServiceSafetyStatus(str, Enum):
    PASSED = "PASSED"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True)
class ExternalServiceSafetyResult:
    status: ExternalServiceSafetyStatus
    request: ExternalServiceVerificationRequest | None
    checked_at: datetime
    reason: str

    @property
    def probe_authorized(self):
        return False

    @property
    def finalization_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False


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


def _fresh(value, current):
    return (
        _aware(value)
        and _aware(current)
        and timedelta(0)
        <= current - value
        <= MAX_EXTERNAL_SAFETY_AGE
    )


def _valid_snapshot(record):
    return (
        isinstance(record, DNSRecordSnapshot)
        and isinstance(record.record_type, DNSRecordType)
        and type(record.proxied) is bool
        and type(record.ttl) is int
    )


def _validated_request(request):
    if not isinstance(
        request,
        ExternalServiceVerificationRequest,
    ):
        raise ValueError("Invalid service verification request")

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
            raise ValueError("Invalid verification setting")

    if not _aware(request.requested_at):
        raise ValueError("Invalid request timestamp")

    return ExternalServiceVerificationRequest.model_validate(
        request.model_dump()
    )


@dataclass(frozen=True)
class ExternalServiceSafetyConfig:
    dns_config: CloudflareDNSSafetyConfig
    dns_executor: str
    dns_verifier: str
    target: ExternalServiceTarget
    observation_provider: str
    probe_provider: str
    service_verifier: str

    required_consecutive_successes: int
    minimum_probe_interval_seconds: int
    verification_window_seconds: int

    def __post_init__(self):
        if not isinstance(
            self.dns_config,
            CloudflareDNSSafetyConfig,
        ):
            raise ValueError("Invalid DNS configuration")

        if not isinstance(
            self.target,
            ExternalServiceTarget,
        ):
            raise ValueError("Invalid service configuration")

        if type(self.target.cloudflare_proxied) is not bool:
            raise ValueError("Invalid proxy configuration")

        target = ExternalServiceTarget.model_validate(
            self.target.model_dump()
        )

        identities = (
            self.dns_executor,
            self.dns_verifier,
            self.observation_provider,
            self.probe_provider,
            self.service_verifier,
            self.dns_config.observation_provider,
            self.dns_config.write_executor,
            self.dns_config.write_verifier,
        )

        for identity in identities:
            if (
                not _valid_identifier(identity)
                or identity.startswith("internal:")
            ):
                raise ValueError("Invalid provider identity")

        if len(set(identities)) != len(identities):
            raise ValueError("Provider identities must differ")

        desired = self.dns_config.desired_record

        if (
            target.hostname != desired.name
            or target.cloudflare_proxied is not desired.proxied
        ):
            raise ValueError(
                "Service target does not match DNS configuration"
            )

        limits = (
            (
                self.required_consecutive_successes,
                2,
                10,
            ),
            (
                self.minimum_probe_interval_seconds,
                1,
                60,
            ),
            (
                self.verification_window_seconds,
                2,
                600,
            ),
        )

        for value, minimum, maximum in limits:
            if (
                type(value) is not int
                or not minimum <= value <= maximum
            ):
                raise ValueError(
                    "Invalid service verification limits"
                )

        minimum_duration = (
            self.required_consecutive_successes - 1
        ) * self.minimum_probe_interval_seconds

        if self.verification_window_seconds <= minimum_duration:
            raise ValueError("Verification window is too short")

        object.__setattr__(self, "target", target)


@dataclass(frozen=True)
class ExternalServicePostTransitionEvidence:
    request: ExternalServiceVerificationRequest
    provider: str
    checked_at: datetime
    evidence_reference: str

    observed_record: DNSRecordSnapshot
    observed_recovery_site_id: str
    observed_origin_id: str | None

    recovery_site_ready: bool
    persistent_fencing_confirmed: bool
    primary_role_confirmed: bool
    operator_state_confirmed: bool
    database_identity_confirmed: bool
    database_writable_confirmed: bool
    recovery_ingress_ready: bool
    dns_record_identity_confirmed: bool
    dns_configuration_confirmed: bool
    expected_origin_confirmed: bool
    service_health_confirmed: bool = False


ContextReader = Callable[
    [str],
    PostgresWriteExecutionContext | None,
]

EvidenceProvider = Callable[
    [ExternalServiceVerificationRequest],
    ExternalServicePostTransitionEvidence | None,
]


def _context_error(context, request, current):
    if not isinstance(
        context,
        PostgresWriteExecutionContext,
    ):
        return "Recovery execution context is unavailable"

    if (
        context.event_id != request.event_id
        or context.incident_id != request.incident_id
    ):
        return "Recovery context identity mismatch"

    if context.failure_type != "SITE_OUTAGE":
        return "Unsupported recovery failure type"

    if context.incident_status != "OPEN":
        return "Recovery incident is not open"

    if context.recovery_status != "VERIFYING":
        return "Recovery is not in VERIFYING state"

    if context.lock_owner != request.event_id:
        return "Recovery execution lock is not owned"

    if (
        not _aware(context.lock_acquired_at)
        or context.lock_acquired_at > current
        or context.lock_acquired_at > request.requested_at
    ):
        return "Invalid recovery lock timestamp"

    return None


class ExternalServiceSafetyGate:
    """Validate prerequisites without authorizing external access."""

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
                "Invalid external service safety configuration"
            )

        self._config = config

        self._dns_verifier = CloudflareDNSVerifier(
            config=config.dns_config,
            expected_executor=config.dns_executor,
            expected_verifier=config.dns_verifier,
        )

    def assess(
        self,
        *,
        request: ExternalServiceVerificationRequest,
        dns_execution: CloudflareDNSExecutionResult | None,
        dns_observation: CloudflareDNSVerificationResult | None,
        context_reader: ContextReader | None,
        evidence_provider: EvidenceProvider | None,
        manual_fencing_evidence=None,
        connection=None,
        process_lock=None,
    ) -> ExternalServiceSafetyResult:
        validated_request = None

        def blocked(reason):
            return ExternalServiceSafetyResult(
                status=ExternalServiceSafetyStatus.BLOCKED,
                request=validated_request,
                checked_at=datetime.now(timezone.utc),
                reason=reason,
            )

        try:
            started_at = datetime.now(timezone.utc)
            started_monotonic = monotonic()

            validated_request = _validated_request(request)
            request = validated_request
            config = self._config

            if not _fresh(request.requested_at, started_at):
                return blocked(
                    "Service verification request is stale or future"
                )

            if (
                request.target != config.target
                or request.required_consecutive_successes
                != config.required_consecutive_successes
                or request.minimum_probe_interval_seconds
                != config.minimum_probe_interval_seconds
                or request.verification_window_seconds
                != config.verification_window_seconds
            ):
                return blocked(
                    "Service verification configuration mismatch"
                )

            if (
                not callable(context_reader)
                or not callable(evidence_provider)
            ):
                return blocked(
                    "Trusted safety dependencies are unavailable"
                )

            context_before = context_reader(request.event_id)

            error = _context_error(
                context_before,
                request,
                datetime.now(timezone.utc),
            )

            if error is not None:
                return blocked(error)

            if not isinstance(
                dns_execution,
                CloudflareDNSExecutionResult,
            ):
                return blocked(
                    "DNS execution evidence is unavailable"
                )

            if not isinstance(
                dns_observation,
                CloudflareDNSVerificationResult,
            ):
                return blocked(
                    "DNS verification evidence is unavailable"
                )

            if (
                dns_execution.status
                is not CloudflareDNSExecutionStatus.UPDATED
                or dns_observation.status
                is not CloudflareDNSVerificationStatus.VERIFIED
            ):
                return blocked(
                    "DNS transition has not been verified"
                )

            dns_request = dns_execution.request

            if not isinstance(
                dns_request,
                CloudflareDNSRequest,
            ):
                return blocked("Invalid DNS request identity")

            if not isinstance(
                dns_observation.request,
                CloudflareDNSRequest,
            ):
                return blocked("Invalid DNS observation identity")

            if not all(
                _valid_snapshot(record)
                for record in (
                    dns_request.previous_record,
                    dns_request.desired_record,
                    dns_observation.request.previous_record,
                    dns_observation.request.desired_record,
                    dns_execution.observed_record,
                    dns_observation.observed_record,
                )
            ):
                return blocked("Invalid DNS record evidence")

            if (
                dns_request.event_id != request.event_id
                or dns_request.incident_id != request.incident_id
                or dns_request.operation_id
                != request.dns_operation_id
                or dns_request.fencing_operation_id
                != request.fencing_operation_id
                or dns_request.promotion_operation_id
                != request.promotion_operation_id
                or dns_request.write_operation_id
                != request.write_operation_id
                or dns_request != dns_observation.request
            ):
                return blocked(
                    "Previous recovery operation identity mismatch"
                )

            if not all(
                _aware(value)
                for value in (
                    dns_request.requested_at,
                    dns_execution.completed_at,
                    dns_observation.checked_at,
                )
            ):
                return blocked("Invalid DNS evidence timestamp")

            if not (
                context_before.lock_acquired_at
                <= dns_request.requested_at
                <= dns_execution.completed_at
                <= dns_observation.checked_at
                <= request.requested_at
            ):
                return blocked(
                    "Recovery operation ordering is inconsistent"
                )

            verified_dns = self._dns_verifier.verify(
                request=dns_request,
                execution=dns_execution,
                observation=dns_observation,
            )

            if (
                verified_dns.status
                is not CloudflareDNSVerificationStatus.VERIFIED
            ):
                return blocked(
                    "Independent DNS verification did not pass"
                )

            collection_started = datetime.now(timezone.utc)

            evidence = evidence_provider(request)

            if not isinstance(
                evidence,
                ExternalServicePostTransitionEvidence,
            ):
                return blocked(
                    "Current infrastructure evidence is unavailable"
                )

            if (
                _validated_request(evidence.request) != request
                or evidence.provider
                != config.observation_provider
            ):
                return blocked(
                    "Infrastructure evidence identity mismatch"
                )

            if (
                not _valid_identifier(
                    evidence.evidence_reference,
                    512,
                )
                or evidence.evidence_reference in {
                    dns_execution.evidence_reference,
                    verified_dns.evidence_reference,
                }
            ):
                return blocked(
                    "Independent current evidence is unavailable"
                )

            if not _valid_snapshot(evidence.observed_record):
                return blocked(
                    "Invalid current DNS record evidence"
                )

            observed = DNSRecordSnapshot.model_validate(
                evidence.observed_record.model_dump()
            )

            if observed != config.dns_config.desired_record:
                return blocked(
                    "Current DNS record differs from desired record"
                )

            if (
                evidence.observed_recovery_site_id
                != request.target.expected_recovery_site_id
                or (
                    not request.target.service_health_only
                    and evidence.observed_origin_id
                    != request.target.expected_origin_id
                )
            ):
                return blocked(
                    "Recovery site or origin identity mismatch"
                )

            from app.services.manual_downstream_authority import (
                validate_downstream_authority,
            )

            fencing_assessment = validate_downstream_authority(
                connection=connection,
                process_lock=process_lock,
                request=request,
                manual_evidence=manual_fencing_evidence,
                lock_acquired_at=context_before.lock_acquired_at,
                expected_target_id=(
                    config.dns_config.write_config
                    .promotion_config.primary_target_id
                ),
                independently_confirmed=(
                    evidence.persistent_fencing_confirmed
                ),
            )

            checks = (
                (
                    evidence.recovery_site_ready,
                    "Recovery site readiness is not confirmed",
                ),
                (
                    evidence.primary_role_confirmed,
                    "PostgreSQL primary role is not confirmed",
                ),
                (
                    evidence.operator_state_confirmed,
                    "CNPG operator state is not confirmed",
                ),
                (
                    evidence.database_identity_confirmed,
                    "Database identity is not confirmed",
                ),
                (
                    evidence.database_writable_confirmed,
                    "Database write readiness is not confirmed",
                ),
                (
                    evidence.recovery_ingress_ready,
                    "Recovery ingress is not ready",
                ),
                (
                    evidence.dns_record_identity_confirmed,
                    "DNS record identity is not confirmed",
                ),
                (
                    evidence.dns_configuration_confirmed,
                    "Current DNS configuration is not confirmed",
                ),
                (
                    (
                        evidence.service_health_confirmed is True
                        and evidence.expected_origin_confirmed is False
                        and evidence.observed_origin_id is None
                        if request.target.service_health_only
                        else evidence.expected_origin_confirmed
                    ),
                    "Required service verification policy not satisfied",
                ),
            )

            for value, reason in checks:
                if value is not True:
                    return blocked(reason)

            context_after = context_reader(request.event_id)

            current = datetime.now(timezone.utc)
            elapsed = monotonic() - started_monotonic

            if (
                current < started_at
                or current < collection_started
                or not 0 <= elapsed <= 30
            ):
                return blocked(
                    "Safety assessment exceeded time limits"
                )

            error = _context_error(
                context_after,
                request,
                current,
            )

            if error is not None:
                return blocked(error)

            if context_before != context_after:
                return blocked(
                    "Recovery context changed during assessment"
                )

            if (
                not _fresh(evidence.checked_at, current)
                or evidence.checked_at < collection_started
            ):
                return blocked(
                    "Current infrastructure evidence is stale"
                )

            if fencing_assessment is not None:
                if not _fresh(
                    fencing_assessment.checked_at, current
                ):
                    return blocked(
                        "Manual fencing assessment expired"
                    )

                process_lock.assert_owned()

            if not _fresh(request.requested_at, current):
                return blocked(
                    "Service verification request expired"
                )

            deadline = (
                request.requested_at
                + timedelta(
                    seconds=request.verification_window_seconds
                )
            )

            minimum_remaining = timedelta(
                seconds=(
                    request.required_consecutive_successes - 1
                ) * request.minimum_probe_interval_seconds
            )

            if deadline - current <= minimum_remaining:
                return blocked(
                    "Insufficient remaining verification window"
                )

            return ExternalServiceSafetyResult(
                status=ExternalServiceSafetyStatus.PASSED,
                request=request,
                checked_at=current,
                reason=(
                    "External service safety metadata passed; "
                    "trusted probe authorization is still required"
                ),
            )

        except Exception:
            return blocked(
                "External service safety assessment failed"
            )
