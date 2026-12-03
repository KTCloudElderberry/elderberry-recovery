"""Fail-closed Cloudflare DNS recovery policy.

Policy decisions are advisory metadata only.

This module never authorizes DNS mutations, retries,
automatic rollback, next-stage execution, or lock release.

Durable operation history and atomic authorization
must be implemented separately.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum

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
from app.services.cloudflare_dns_verifier import (
    CloudflareDNSVerifier,
)


MAX_DNS_POLICY_AGE = timedelta(seconds=30)


class CloudflareDNSAction(str, Enum):
    BLOCKED = "BLOCKED"
    AUTHORIZATION_REQUIRED = "AUTHORIZATION_REQUIRED"
    DUPLICATE = "DUPLICATE"
    VERIFY_REQUIRED = "VERIFY_REQUIRED"
    RECONCILE_REQUIRED = "RECONCILE_REQUIRED"
    HOLD = "HOLD"
    NEXT_STAGE_CANDIDATE = "NEXT_STAGE_CANDIDATE"


@dataclass(frozen=True)
class CloudflareDNSPolicyDecision:
    action: CloudflareDNSAction
    operation_id: str | None
    reason: str

    @property
    def submission_allowed(self) -> bool:
        return False

    @property
    def retry_allowed(self) -> bool:
        return False

    @property
    def rollback_allowed(self) -> bool:
        return False

    @property
    def next_stage_authorized(self) -> bool:
        return False

    @property
    def lock_release_allowed(self) -> bool:
        return False


def _decision(action, request, reason):
    operation_id = None

    if isinstance(request, CloudflareDNSRequest):
        value = request.operation_id

        if (
            type(value) is str
            and bool(value)
            and value == value.strip()
            and len(value) <= 128
        ):
            operation_id = value

    return CloudflareDNSPolicyDecision(
        action=action,
        operation_id=operation_id,
        reason=reason,
    )


def _validate_request(request):
    if not isinstance(
        request,
        CloudflareDNSRequest,
    ):
        raise ValueError("Invalid DNS request")

    for record in (
        request.previous_record,
        request.desired_record,
    ):
        if not isinstance(
            record,
            DNSRecordSnapshot,
        ):
            raise ValueError("Invalid DNS record")

        if (
            not isinstance(
                record.record_type,
                DNSRecordType,
            )
            or type(record.proxied) is not bool
            or type(record.ttl) is not int
        ):
            raise ValueError(
                "Invalid DNS record metadata"
            )

    validated = CloudflareDNSRequest.model_validate(
        request.model_dump()
    )

    timestamp = validated.requested_at

    if (
        not isinstance(timestamp, datetime)
        or timestamp.tzinfo is None
        or timestamp.utcoffset() is None
        or timestamp > datetime.now(timezone.utc)
    ):
        raise ValueError("Invalid DNS request timestamp")

    return validated


def _operation_ids(request):
    return {
        request.operation_id,
        request.fencing_operation_id,
        request.promotion_operation_id,
        request.write_operation_id,
    }


def _record_identity(request):
    record = request.previous_record

    return (
        record.zone_id,
        record.record_id,
    )


def _logical_target(request):
    return (
        request.zone_name,
        request.previous_record.name,
    )


class CloudflareDNSPolicy:
    """Assess DNS submission and outcome without side effects."""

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

        self._verifier = CloudflareDNSVerifier(
            config=config,
            expected_executor=expected_executor,
            expected_verifier=expected_verifier,
        )

        self._config = config
        self._expected_executor = expected_executor

    def _matches_target(self, request):
        config = self._config

        return (
            request.zone_name == config.zone_name
            and request.previous_record
            == config.previous_record
            and request.desired_record
            == config.desired_record
        )

    def assess_submission(
        self,
        *,
        request: CloudflareDNSRequest,
        existing_requests:
            tuple[CloudflareDNSRequest, ...] | None,
    ) -> CloudflareDNSPolicyDecision:

        def decide(action, reason):
            return _decision(
                action,
                request,
                reason,
            )

        try:
            request = _validate_request(request)

            if not self._matches_target(request):
                return decide(
                    CloudflareDNSAction.BLOCKED,
                    "DNS target does not match configuration",
                )

            if not (
                timedelta(0)
                <= datetime.now(timezone.utc)
                - request.requested_at
                <= MAX_DNS_POLICY_AGE
            ):
                return decide(
                    CloudflareDNSAction.BLOCKED,
                    "DNS submission request is stale",
                )

            if type(existing_requests) is not tuple:
                return decide(
                    CloudflareDNSAction.BLOCKED,
                    "DNS operation history is unavailable",
                )

            duplicate = False

            for existing in existing_requests:
                previous = _validate_request(existing)

                if previous == request:
                    duplicate = True
                    continue

                if (
                    previous.operation_id
                    == request.operation_id
                ):
                    return decide(
                        CloudflareDNSAction.BLOCKED,
                        "Conflicting DNS operation identity",
                    )

                if (
                    previous.event_id == request.event_id
                    or previous.incident_id
                    == request.incident_id
                ):
                    return decide(
                        CloudflareDNSAction.BLOCKED,
                        "DNS operation already exists for incident",
                    )

                if (
                    _operation_ids(previous)
                    & _operation_ids(request)
                ):
                    return decide(
                        CloudflareDNSAction.BLOCKED,
                        "Recovery operation identity was reused",
                    )

                if (
                    _record_identity(previous)
                    == _record_identity(request)
                    or _logical_target(previous)
                    == _logical_target(request)
                ):
                    return decide(
                        CloudflareDNSAction.BLOCKED,
                        "DNS target has unresolved operation history",
                    )

            if duplicate:
                return decide(
                    CloudflareDNSAction.DUPLICATE,
                    "Identical DNS operation already exists",
                )

            return decide(
                CloudflareDNSAction.AUTHORIZATION_REQUIRED,
                "Internal atomic execution authorization required",
            )

        except Exception:
            return decide(
                CloudflareDNSAction.BLOCKED,
                "DNS submission policy validation failed",
            )

    def assess_outcome(
        self,
        *,
        request: CloudflareDNSRequest,
        execution: CloudflareDNSExecutionResult | None,
        observation:
            CloudflareDNSVerificationResult | None,
    ) -> CloudflareDNSPolicyDecision:

        def decide(action, reason):
            return _decision(
                action,
                request,
                reason,
            )

        try:
            request = _validate_request(request)

            if not self._matches_target(request):
                return decide(
                    CloudflareDNSAction.BLOCKED,
                    "DNS target does not match configuration",
                )

            validated = (
                validate_cloudflare_dns_execution_result(
                    request=request,
                    result=execution,
                    expected_executor=self._expected_executor,
                )
            )

            if (
                validated.status
                is CloudflareDNSExecutionStatus.UNKNOWN
            ):
                return decide(
                    CloudflareDNSAction.RECONCILE_REQUIRED,
                    "DNS mutation outcome is uncertain",
                )

            if (
                validated.status
                is CloudflareDNSExecutionStatus.FAILED
            ):
                if (
                    observation is not None
                    or validated.api_success_confirmed
                    or validated.observed_record is not None
                ):
                    return decide(
                        CloudflareDNSAction.RECONCILE_REQUIRED,
                        "DNS failure has conflicting evidence",
                    )

                return decide(
                    CloudflareDNSAction.HOLD,
                    "DNS execution failed; mutation remains blocked",
                )

            if (
                validated.status
                is not CloudflareDNSExecutionStatus.UPDATED
            ):
                return decide(
                    CloudflareDNSAction.RECONCILE_REQUIRED,
                    "Unrecognized DNS execution outcome",
                )

            if observation is None:
                return decide(
                    CloudflareDNSAction.VERIFY_REQUIRED,
                    "Independent DNS readback is required",
                )

            verification = self._verifier.verify(
                request=request,
                execution=validated,
                observation=observation,
            )

            if (
                verification.status
                is CloudflareDNSVerificationStatus.VERIFIED
            ):
                return decide(
                    CloudflareDNSAction.NEXT_STAGE_CANDIDATE,
                    "DNS configuration verified; service verification pending",
                )

            if (
                verification.status
                is CloudflareDNSVerificationStatus.NOT_VERIFIED
            ):
                return decide(
                    CloudflareDNSAction.RECONCILE_REQUIRED,
                    "Independent DNS configuration mismatch",
                )

            return decide(
                CloudflareDNSAction.RECONCILE_REQUIRED,
                "Independent DNS verification is inconclusive",
            )

        except Exception:
            return decide(
                CloudflareDNSAction.BLOCKED,
                "DNS outcome policy validation failed",
            )
