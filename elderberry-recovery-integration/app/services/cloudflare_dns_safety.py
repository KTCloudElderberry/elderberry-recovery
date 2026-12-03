"""Fail-closed Cloudflare DNS transition safety assessment.

This module validates recovery metadata and internal
observation contracts only.

It does not call Cloudflare, resolve DNS, execute SQL,
modify recovery state, release locks, or authorize mutations.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
import time

from app.models.cloudflare_dns import (
    CloudflareDNSRequest,
    DNSRecordSnapshot,
)
from app.models.primary_fencing import (
    FencingExecutionResult,
    FencingVerificationResult,
    FencingVerificationStatus,
)
from app.models.cnpg_promotion import (
    CNPGPromotionExecutionResult,
    CNPGPromotionVerificationResult,
    CNPGPromotionVerificationStatus,
)
from app.models.postgres_write_verification import (
    PostgresWriteExecutionResult,
    PostgresWriteVerificationResult,
    PostgresWriteVerificationStatus,
)
from app.services.primary_fencing_verifier import (
    PrimaryFencingVerifier,
)
from app.services.cnpg_promotion_verifier import (
    CNPGPromotionVerifier,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyConfig,
    PostgresWriteExecutionContext,
)
from app.services.postgres_write_verifier import (
    PostgresWriteVerifier,
)


MAX_DNS_EVIDENCE_AGE = timedelta(seconds=30)


class CloudflareDNSSafetyStatus(str, Enum):
    PASSED = "PASSED"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True)
class CloudflareDNSSafetyResult:
    status: CloudflareDNSSafetyStatus
    request: CloudflareDNSRequest | None
    checked_at: datetime
    reason: str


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
        <= MAX_DNS_EVIDENCE_AGE
    )


@dataclass(frozen=True)
class CloudflareDNSSafetyConfig:
    write_config: PostgresWriteSafetyConfig
    write_executor: str
    write_verifier: str
    zone_name: str
    previous_record: DNSRecordSnapshot
    desired_record: DNSRecordSnapshot
    observation_provider: str

    def __post_init__(self):
        if not isinstance(
            self.write_config,
            PostgresWriteSafetyConfig,
        ):
            raise ValueError("Invalid write configuration")

        for identity in (
            self.write_executor,
            self.write_verifier,
            self.observation_provider,
        ):
            if not _valid_identifier(identity):
                raise ValueError("Invalid provider identity")

            if identity.startswith("internal:"):
                raise ValueError("Reserved provider identity")

        if len({
            self.write_executor,
            self.write_verifier,
            self.observation_provider,
        }) != 3:
            raise ValueError(
                "Execution and observation identities must differ"
            )

        if not _valid_identifier(self.zone_name, 253):
            raise ValueError("Invalid zone name")

        for record in (
            self.previous_record,
            self.desired_record,
        ):
            if not isinstance(record, DNSRecordSnapshot):
                raise ValueError("Invalid DNS record configuration")

        previous = DNSRecordSnapshot.model_validate(
            self.previous_record.model_dump()
        )

        desired = DNSRecordSnapshot.model_validate(
            self.desired_record.model_dump()
        )

        if _record_identity(previous) != _record_identity(desired):
            raise ValueError("DNS record identity must remain unchanged")

        if previous.content == desired.content:
            raise ValueError("DNS destination must change")

        if (
            previous.proxied != desired.proxied
            or previous.ttl != desired.ttl
        ):
            raise ValueError(
                "DNS proxy and TTL settings must remain unchanged"
            )

        if not (
            previous.name == self.zone_name
            or previous.name.endswith("." + self.zone_name)
        ):
            raise ValueError("DNS record is outside configured zone")

        object.__setattr__(
            self,
            "previous_record",
            previous,
        )

        object.__setattr__(
            self,
            "desired_record",
            desired,
        )


@dataclass(frozen=True)
class CloudflarePreTransitionEvidence:
    request: CloudflareDNSRequest
    provider: str
    checked_at: datetime
    evidence_reference: str
    observed_record: DNSRecordSnapshot
    recovery_site_ready: bool
    persistent_fencing_confirmed: bool
    primary_role_confirmed: bool
    operator_state_confirmed: bool
    database_identity_confirmed: bool
    database_writable_confirmed: bool
    recovery_ingress_ready: bool
    dns_zone_identity_confirmed: bool
    dns_record_identity_confirmed: bool
    desired_destination_confirmed: bool


ContextReader = Callable[
    [str],
    PostgresWriteExecutionContext | None,
]

EvidenceProvider = Callable[
    [CloudflareDNSRequest],
    CloudflarePreTransitionEvidence | None,
]


def _record_identity(record):
    return (
        record.zone_id,
        record.record_id,
        record.name,
        record.record_type,
    )


def _context_error(context, request, current):
    if not isinstance(
        context,
        PostgresWriteExecutionContext,
    ):
        return "Execution context is unavailable"

    if (
        context.event_id != request.event_id
        or context.incident_id != request.incident_id
    ):
        return "Recovery identity mismatch"

    if context.failure_type != "SITE_OUTAGE":
        return "Unsupported failure type"

    if context.incident_status != "OPEN":
        return "Incident is not open"

    if context.recovery_status != "RECOVERING":
        return "Recovery is not in RECOVERING state"

    if context.lock_owner != request.event_id:
        return "Recovery does not own the global lock"

    if (
        not _aware(context.lock_acquired_at)
        or context.lock_acquired_at > current
        or context.lock_acquired_at > request.requested_at
    ):
        return "Invalid lock acquisition timestamp"

    return None


class CloudflareDNSSafetyGate:
    """Assess DNS transition safety without mutation authority."""

    def __init__(
        self,
        *,
        config: CloudflareDNSSafetyConfig,
    ):
        if not isinstance(
            config,
            CloudflareDNSSafetyConfig,
        ):
            raise ValueError("Invalid DNS safety configuration")

        self._config = config

        write_config = config.write_config
        promotion_config = write_config.promotion_config

        self._fencing_verifier = PrimaryFencingVerifier(
            configured_target_id=(
                promotion_config.primary_target_id
            ),
            expected_executor=(
                promotion_config.fencing_executor
            ),
            expected_verifier=(
                promotion_config.fencing_verifier
            ),
        )

        self._promotion_verifier = CNPGPromotionVerifier(
            config=promotion_config,
            expected_executor=write_config.promotion_executor,
            expected_verifier=write_config.promotion_verifier,
        )

        self._write_verifier = PostgresWriteVerifier(
            config=write_config,
            expected_executor=config.write_executor,
            expected_verifier=config.write_verifier,
        )

    def assess(
        self,
        *,
        manual_fencing_evidence=None,
        connection=None,
        process_lock=None,
        request: CloudflareDNSRequest,
        fencing_execution: FencingExecutionResult | None,
        fencing_observation: FencingVerificationResult | None,
        promotion_execution: CNPGPromotionExecutionResult | None,
        promotion_observation: CNPGPromotionVerificationResult | None,
        write_execution: PostgresWriteExecutionResult | None,
        write_observation: PostgresWriteVerificationResult | None,
        context_reader: ContextReader | None,
        evidence_provider: EvidenceProvider | None,
    ) -> CloudflareDNSSafetyResult:
        validated_request = None

        def blocked(reason):
            return CloudflareDNSSafetyResult(
                status=CloudflareDNSSafetyStatus.BLOCKED,
                request=validated_request,
                checked_at=datetime.now(timezone.utc),
                reason=reason,
            )

        try:
            started_at = datetime.now(timezone.utc)
            started_monotonic = time.monotonic()

            if not isinstance(
                request,
                CloudflareDNSRequest,
            ):
                return blocked("Invalid DNS request")

            validated_request = (
                CloudflareDNSRequest.model_validate(
                    request.model_dump()
                )
            )

            request = validated_request

            if not _is_fresh(
                request.requested_at,
                started_at,
            ):
                return blocked(
                    "DNS request is stale or future-dated"
                )

            config = self._config
            write_config = config.write_config
            promotion_config = write_config.promotion_config

            if (
                request.zone_name != config.zone_name
                or request.previous_record
                != config.previous_record
                or request.desired_record
                != config.desired_record
            ):
                return blocked(
                    "DNS target does not match configuration"
                )

            if not callable(context_reader):
                return blocked(
                    "Internal execution context reader is unavailable"
                )

            if not callable(evidence_provider):
                return blocked(
                    "Pre-transition evidence provider is unavailable"
                )

            initial_context = context_reader(
                request.event_id
            )

            error = _context_error(
                initial_context,
                request,
                datetime.now(timezone.utc),
            )

            if error:
                return blocked(error)

            if manual_fencing_evidence is not None:
                from app.services.manual_downstream_fencing import (
                    validate_downstream_manual_fencing,
                )

                if (
                    fencing_execution is not None
                    or fencing_observation is not None
                ):
                    return blocked(
                        "Conflicting fencing authorities"
                    )

                manual_assessment = validate_downstream_manual_fencing(
                    connection=connection,
                    process_lock=process_lock,
                    request=request,
                    evidence=manual_fencing_evidence,
                    lock_acquired_at=initial_context.lock_acquired_at,
                    expected_target_id=promotion_config.primary_target_id,
                )

                fencing_order = (
                    manual_fencing_evidence.operation.requested_at,
                    manual_fencing_evidence.recorded_at,
                )

                fencing_freshness = (
                    manual_assessment.checked_at,
                )

            else:
                if not isinstance(
                    fencing_execution,
                    FencingExecutionResult,
                ):
                    return blocked(
                        "Fencing execution evidence is unavailable"
                    )

                if not isinstance(
                    fencing_observation,
                    FencingVerificationResult,
                ):
                    return blocked(
                        "Independent fencing evidence is unavailable"
                    )

                if (
                    fencing_observation.write_block_confirmed
                    is not True
                    or fencing_observation.persistent_fence_confirmed
                    is not True
                ):
                    return blocked(
                        "Persistent fencing is not confirmed"
                    )

                fencing_request = fencing_execution.request

                if (
                    fencing_request.event_id != request.event_id
                    or fencing_request.incident_id
                    != request.incident_id
                    or fencing_request.operation_id
                    != request.fencing_operation_id
                    or fencing_request.target_id
                    != promotion_config.primary_target_id
                ):
                    return blocked(
                        "Fencing operation identity mismatch"
                    )

                verified_fencing = self._fencing_verifier.verify(
                    request=fencing_request,
                    execution=fencing_execution,
                    observation=fencing_observation,
                )

                if (
                    verified_fencing.status
                    is not FencingVerificationStatus.VERIFIED
                ):
                    return blocked(
                        "Primary fencing verification did not pass"
                    )

                fencing_order = (
                    fencing_request.requested_at,
                    fencing_execution.completed_at,
                    verified_fencing.checked_at,
                )

                fencing_freshness = fencing_order

            if not isinstance(
                promotion_execution,
                CNPGPromotionExecutionResult,
            ):
                return blocked(
                    "Promotion execution evidence is unavailable"
                )

            if not isinstance(
                promotion_observation,
                CNPGPromotionVerificationResult,
            ):
                return blocked(
                    "Independent promotion evidence is unavailable"
                )

            promotion_request = promotion_execution.request

            if (
                promotion_request.event_id
                != request.event_id
                or promotion_request.incident_id
                != request.incident_id
                or promotion_request.operation_id
                != request.promotion_operation_id
                or promotion_request.fencing_operation_id
                != request.fencing_operation_id
            ):
                return blocked(
                    "Promotion operation identity mismatch"
                )

            verified_promotion = self._promotion_verifier.verify(
                request=promotion_request,
                execution=promotion_execution,
                observation=promotion_observation,
            )

            if (
                verified_promotion.status
                is not CNPGPromotionVerificationStatus.VERIFIED
            ):
                return blocked(
                    "CNPG promotion verification did not pass"
                )

            if not isinstance(
                write_execution,
                PostgresWriteExecutionResult,
            ):
                return blocked(
                    "PostgreSQL write execution is unavailable"
                )

            if not isinstance(
                write_observation,
                PostgresWriteVerificationResult,
            ):
                return blocked(
                    "Independent PostgreSQL observation is unavailable"
                )

            write_request = write_execution.request

            if (
                write_request.event_id != request.event_id
                or write_request.incident_id
                != request.incident_id
                or write_request.operation_id
                != request.write_operation_id
                or write_request.fencing_operation_id
                != request.fencing_operation_id
                or write_request.promotion_operation_id
                != request.promotion_operation_id
                or write_request.kubernetes_cluster_id
                != promotion_request.kubernetes_cluster_id
                or write_request.namespace
                != promotion_request.namespace
                or write_request.cluster_name
                != promotion_request.cluster_name
                or write_request.cluster_uid
                != promotion_request.cluster_uid
                or write_request.primary_instance
                != verified_promotion.observed_primary_instance
            ):
                return blocked(
                    "PostgreSQL write operation identity mismatch"
                )

            verified_write = self._write_verifier.verify(
                request=write_request,
                execution=write_execution,
                observation=write_observation,
            )

            if (
                verified_write.status
                is not PostgresWriteVerificationStatus.VERIFIED
            ):
                return blocked(
                    "PostgreSQL persisted write is not verified"
                )

            ordered_fencing = (
                initial_context.lock_acquired_at,
                *fencing_order,
                promotion_request.requested_at,
            )

            if any(
                earlier > later
                for earlier, later in zip(
                    ordered_fencing,
                    ordered_fencing[1:],
                )
            ):
                return blocked(
                    "Fencing operation timestamps are inconsistent"
                )

            if not (
                promotion_request.requested_at
                <= promotion_execution.completed_at
                <= verified_promotion.checked_at
                <= write_request.requested_at
                <= write_execution.completed_at
                <= verified_write.checked_at
                <= request.requested_at
            ):
                return blocked(
                    "Recovery operation timestamps are inconsistent"
                )

            collection_started_at = datetime.now(
                timezone.utc
            )

            evidence = evidence_provider(request)

            if not isinstance(
                evidence,
                CloudflarePreTransitionEvidence,
            ):
                return blocked(
                    "Invalid pre-transition evidence"
                )

            if (
                not isinstance(
                    evidence.request,
                    CloudflareDNSRequest,
                )
                or evidence.request != request
                or evidence.provider
                != config.observation_provider
            ):
                return blocked(
                    "Pre-transition evidence identity mismatch"
                )

            if not _valid_identifier(
                evidence.evidence_reference,
                512,
            ):
                return blocked(
                    "Pre-transition evidence reference is missing"
                )

            if not isinstance(
                evidence.observed_record,
                DNSRecordSnapshot,
            ):
                return blocked(
                    "Current DNS record is unavailable"
                )

            observed_record = DNSRecordSnapshot.model_validate(
                evidence.observed_record.model_dump()
            )

            if observed_record != request.previous_record:
                return blocked(
                    "Current DNS record differs from expected state"
                )

            from app.services.manual_downstream_authority import (
                validate_downstream_authority,
            )

            refreshed_fencing = validate_downstream_authority(
                connection=connection,
                process_lock=process_lock,
                request=request,
                manual_evidence=manual_fencing_evidence,
                lock_acquired_at=initial_context.lock_acquired_at,
                expected_target_id=promotion_config.primary_target_id,
                independently_confirmed=(
                    evidence.persistent_fencing_confirmed
                ),
            )

            if refreshed_fencing is not None:
                fencing_freshness = (
                    *fencing_freshness,
                    refreshed_fencing.checked_at,
                )

            confirmations = (
                evidence.recovery_site_ready,
                evidence.primary_role_confirmed,
                evidence.operator_state_confirmed,
                evidence.database_identity_confirmed,
                evidence.database_writable_confirmed,
                evidence.recovery_ingress_ready,
                evidence.dns_zone_identity_confirmed,
                evidence.dns_record_identity_confirmed,
                evidence.desired_destination_confirmed,
            )

            if any(
                value is not True
                for value in confirmations
            ):
                return blocked(
                    "Required pre-transition checks did not pass"
                )

            latest_context = context_reader(
                request.event_id
            )

            current = datetime.now(timezone.utc)

            error = _context_error(
                latest_context,
                request,
                current,
            )

            if error:
                return blocked(error)

            if latest_context != initial_context:
                return blocked(
                    "Recovery context changed during assessment"
                )

            if (
                current < started_at
                or collection_started_at < started_at
                or current < collection_started_at
            ):
                return blocked(
                    "Clock moved backwards during assessment"
                )

            elapsed = (
                time.monotonic() - started_monotonic
            )

            if not (
                0 <= elapsed
                <= MAX_DNS_EVIDENCE_AGE.total_seconds()
            ):
                return blocked(
                    "DNS safety assessment exceeded time limit"
                )

            if (
                not _aware(evidence.checked_at)
                or evidence.checked_at < collection_started_at
            ):
                return blocked(
                    "Evidence predates current assessment"
                )

            for timestamp in (
                started_at,
                request.requested_at,
                *fencing_freshness,
                promotion_request.requested_at,
                promotion_execution.completed_at,
                verified_promotion.checked_at,
                write_request.requested_at,
                write_execution.completed_at,
                verified_write.checked_at,
                evidence.checked_at,
            ):
                if not _is_fresh(timestamp, current):
                    return blocked(
                        "DNS safety evidence is stale or future-dated"
                    )

            return CloudflareDNSSafetyResult(
                status=CloudflareDNSSafetyStatus.PASSED,
                request=request,
                checked_at=current,
                reason=(
                    "DNS transition safety metadata checks passed; "
                    "mutation authority is not granted"
                ),
            )

        except Exception:
            return blocked(
                "Cloudflare DNS safety assessment failed"
            )
