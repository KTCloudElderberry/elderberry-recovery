"""External service recovery verification metadata.

These models do not perform DNS lookups, HTTP requests,
infrastructure changes, or recovery finalization.
"""

from datetime import timedelta
from enum import Enum
from ipaddress import ip_address
import re
from typing import Annotated

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StringConstraints,
    field_validator,
    model_validator,
)


Identifier = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        max_length=128,
    ),
]

Reason = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        max_length=1024,
    ),
]

EvidenceReference = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        max_length=512,
    ),
]

ServiceHostname = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=3,
        max_length=253,
    ),
]

HealthPath = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        max_length=256,
    ),
]

HTTPStatus = Annotated[
    int,
    Field(strict=True, ge=100, le=599),
]

SuccessHTTPStatus = Annotated[
    int,
    Field(strict=True, ge=200, le=299),
]

RequiredSuccessCount = Annotated[
    int,
    Field(strict=True, ge=2, le=10),
]

ProbeIntervalSeconds = Annotated[
    int,
    Field(strict=True, ge=1, le=60),
]

VerificationWindowSeconds = Annotated[
    int,
    Field(strict=True, ge=2, le=600),
]


def _validate_text(value):
    if (
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or any(
            ord(character) < 32
            or ord(character) == 127
            for character in value
        )
    ):
        raise ValueError("Invalid text value")

    return value


SERVICE_HEALTH_ONLY = "SERVICE_HEALTH_ONLY"


class ExternalServiceVerificationStatus(str, Enum):
    VERIFIED = "VERIFIED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class ExternalServiceTarget(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    service_id: Identifier
    hostname: ServiceHostname
    health_path: HealthPath
    expected_recovery_site_id: Identifier
    expected_origin_id: Identifier
    expected_http_status: SuccessHTTPStatus
    cloudflare_proxied: StrictBool

    @field_validator(
        "service_id",
        "expected_recovery_site_id",
        "expected_origin_id",
    )
    @classmethod
    def validate_identifiers(cls, value):
        return _validate_text(value)

    @field_validator("hostname")
    @classmethod
    def validate_hostname(cls, value):
        if (
            value != value.lower()
            or not value.isascii()
            or value.endswith(".")
        ):
            raise ValueError(
                "Hostname must be canonical ASCII DNS name"
            )

        labels = value.split(".")

        if len(labels) < 2:
            raise ValueError(
                "Fully qualified hostname required"
            )

        for label in labels:
            if not re.fullmatch(
                r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?",
                label,
            ):
                raise ValueError("Invalid DNS label")

        try:
            ip_address(value)
        except ValueError:
            pass
        else:
            raise ValueError(
                "IP literal is not a service hostname"
            )

        if value.endswith(".localhost"):
            raise ValueError(
                "Localhost targets are not permitted"
            )

        return value

    @field_validator("health_path")
    @classmethod
    def validate_health_path(cls, value):
        if (
            not re.fullmatch(
                r"/[A-Za-z0-9._~/-]*",
                value,
            )
            or "//" in value
            or any(
                part in {".", ".."}
                for part in value.split("/")
            )
        ):
            raise ValueError(
                "Invalid health check path"
            )

        return value

    @property
    def service_health_only(self):
        return self.expected_origin_id == SERVICE_HEALTH_ONLY

    @property
    def https_url(self):
        return (
            "https://"
            + self.hostname
            + self.health_path
        )


class ExternalServiceVerificationRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    event_id: Identifier
    incident_id: Identifier
    operation_id: Identifier
    fencing_operation_id: Identifier
    promotion_operation_id: Identifier
    write_operation_id: Identifier
    dns_operation_id: Identifier

    target: ExternalServiceTarget

    required_consecutive_successes: RequiredSuccessCount
    minimum_probe_interval_seconds: ProbeIntervalSeconds
    verification_window_seconds: VerificationWindowSeconds

    requested_at: AwareDatetime

    @field_validator(
        "event_id",
        "incident_id",
        "operation_id",
        "fencing_operation_id",
        "promotion_operation_id",
        "write_operation_id",
        "dns_operation_id",
    )
    @classmethod
    def validate_identifiers(cls, value):
        return _validate_text(value)

    @model_validator(mode="after")
    def validate_request(self):
        operation_ids = {
            self.operation_id,
            self.fencing_operation_id,
            self.promotion_operation_id,
            self.write_operation_id,
            self.dns_operation_id,
        }

        if len(operation_ids) != 5:
            raise ValueError(
                "Recovery operation identifiers must differ"
            )

        minimum_duration = (
            self.required_consecutive_successes - 1
        ) * self.minimum_probe_interval_seconds

        if (
            self.verification_window_seconds
            <= minimum_duration
        ):
            raise ValueError(
                "Verification window is too short"
            )

        return self


class ExternalServiceProbeResult(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: ExternalServiceVerificationRequest
    probe_id: Identifier
    provider: Identifier

    started_at: AwareDatetime
    checked_at: AwareDatetime

    dns_resolution_confirmed: StrictBool = False
    recovery_ingress_confirmed: StrictBool = False
    tls_certificate_confirmed: StrictBool = False
    tls_hostname_confirmed: StrictBool = False
    application_health_confirmed: StrictBool = False
    origin_identity_confirmed: StrictBool = False
    fresh_response_confirmed: StrictBool = False
    redirect_free_confirmed: StrictBool = False

    http_status: HTTPStatus | None = None

    observed_recovery_site_id: Identifier | None = None
    observed_origin_id: Identifier | None = None

    evidence_reference: EvidenceReference | None = None
    reason: Reason

    @field_validator(
        "probe_id",
        "provider",
        "reason",
        "observed_recovery_site_id",
        "observed_origin_id",
        "evidence_reference",
    )
    @classmethod
    def validate_text_fields(cls, value):
        if value is None:
            return None

        return _validate_text(value)

    @model_validator(mode="after")
    def validate_probe(self):
        if not (
            self.request.requested_at
            <= self.started_at
            <= self.checked_at
        ):
            raise ValueError(
                "Invalid probe timestamp ordering"
            )

        deadline = (
            self.request.requested_at
            + timedelta(
                seconds=(
                    self.request.verification_window_seconds
                )
            )
        )

        if self.checked_at > deadline:
            raise ValueError(
                "Probe exceeds verification window"
            )

        if self.origin_identity_confirmed:
            if (
                self.observed_recovery_site_id
                != self.request.target.expected_recovery_site_id
                or self.observed_origin_id
                != self.request.target.expected_origin_id
            ):
                raise ValueError(
                    "Observed origin identity mismatch"
                )

        if self.application_health_confirmed:
            if (
                self.http_status
                != self.request.target.expected_http_status
            ):
                raise ValueError(
                    "Unexpected application HTTP status"
                )

        if self.successful and not self.evidence_reference:
            raise ValueError(
                "Successful probe requires evidence"
            )

        return self

    @property
    def successful(self):
        if self.request.target.service_health_only:
            return all((
                self.dns_resolution_confirmed is True,
                self.recovery_ingress_confirmed is True,
                self.tls_certificate_confirmed is True,
                self.tls_hostname_confirmed is True,
                self.application_health_confirmed is True,
                self.redirect_free_confirmed is True,
                self.origin_identity_confirmed is False,
                self.fresh_response_confirmed is False,
                self.observed_origin_id is None,
                self.http_status
                == self.request.target.expected_http_status,
                self.observed_recovery_site_id
                == self.request.target.expected_recovery_site_id,
                self.reason == "SERVICE_HEALTH_CACHE_BYPASS_CONFIRMED",
                bool(self.evidence_reference),
            ))

        return all((
            self.dns_resolution_confirmed is True,
            self.recovery_ingress_confirmed is True,
            self.tls_certificate_confirmed is True,
            self.tls_hostname_confirmed is True,
            self.application_health_confirmed is True,
            self.origin_identity_confirmed is True,
            self.fresh_response_confirmed is True,
            self.redirect_free_confirmed is True,
            self.http_status
            == self.request.target.expected_http_status,
            self.observed_recovery_site_id
            == self.request.target.expected_recovery_site_id,
            self.observed_origin_id
            == self.request.target.expected_origin_id,
        ))


class ExternalServiceVerificationResult(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: ExternalServiceVerificationRequest
    status: ExternalServiceVerificationStatus
    verifier: Identifier
    checked_at: AwareDatetime

    probes: Annotated[
        tuple[ExternalServiceProbeResult, ...],
        Field(max_length=64),
    ] = ()

    reason: Reason
    evidence_reference: EvidenceReference | None = None

    @field_validator(
        "verifier",
        "reason",
        "evidence_reference",
    )
    @classmethod
    def validate_text_fields(cls, value):
        if value is None:
            return None

        return _validate_text(value)

    @model_validator(mode="after")
    def validate_result(self):
        if self.checked_at < self.request.requested_at:
            raise ValueError(
                "Verification predates request"
            )

        seen_probe_ids = set()
        seen_references = set()
        previous = None
        consecutive_successes = 0

        for probe in self.probes:
            if probe.request != self.request:
                raise ValueError(
                    "Probe request identity mismatch"
                )

            if probe.provider == self.verifier:
                raise ValueError(
                    "Probe provider and verifier must differ"
                )

            if probe.probe_id in seen_probe_ids:
                raise ValueError(
                    "Duplicate probe identifier"
                )

            seen_probe_ids.add(probe.probe_id)

            if probe.evidence_reference is not None:
                if probe.evidence_reference in seen_references:
                    raise ValueError(
                        "Duplicate probe evidence reference"
                    )

                seen_references.add(
                    probe.evidence_reference
                )

            if probe.checked_at > self.checked_at:
                raise ValueError(
                    "Probe postdates verification"
                )

            if previous is not None:
                earliest_start = (
                    previous.checked_at
                    + timedelta(
                        seconds=(
                            self.request
                            .minimum_probe_interval_seconds
                        )
                    )
                )

                if probe.started_at < earliest_start:
                    raise ValueError(
                        "Probe interval is too short"
                    )

            if probe.successful:
                consecutive_successes += 1
            else:
                consecutive_successes = 0

            previous = probe

        if self.status is ExternalServiceVerificationStatus.VERIFIED:
            deadline = (
                self.request.requested_at
                + timedelta(
                    seconds=(
                        self.request
                        .verification_window_seconds
                    )
                )
            )

            if self.checked_at > deadline:
                raise ValueError(
                    "Verification window expired"
                )

            if (
                consecutive_successes
                < self.request.required_consecutive_successes
            ):
                raise ValueError(
                    "Insufficient consecutive successful probes"
                )

            if not self.evidence_reference:
                raise ValueError(
                    "Verified result requires evidence"
                )

            if self.evidence_reference in seen_references:
                raise ValueError(
                    "Verification evidence must be distinct"
                )

        return self

    @property
    def verified(self):
        return (
            self.status
            is ExternalServiceVerificationStatus.VERIFIED
        )

    @property
    def finalization_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False
