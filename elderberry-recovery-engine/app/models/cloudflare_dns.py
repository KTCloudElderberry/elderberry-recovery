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
    model_validator,
)


Identifier = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=128,
    ),
]

CloudflareIdentifier = Annotated[
    str,
    StringConstraints(
        strict=True,
        pattern=r"^[a-f0-9]{32}$",
        min_length=32,
        max_length=32,
    ),
]

DNSName = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        max_length=253,
    ),
]

DNSContent = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        max_length=253,
    ),
]

Reason = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=1024,
    ),
]

EvidenceReference = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=512,
    ),
]

TTL = Annotated[
    int,
    Field(strict=True, ge=1, le=86400),
]


class DNSRecordType(str, Enum):
    A = "A"
    AAAA = "AAAA"
    CNAME = "CNAME"


class CloudflareDNSExecutionStatus(str, Enum):
    UPDATED = "UPDATED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class CloudflareDNSVerificationStatus(str, Enum):
    VERIFIED = "VERIFIED"
    NOT_VERIFIED = "NOT_VERIFIED"
    UNKNOWN = "UNKNOWN"


def _validate_dns_name(value: str) -> None:
    if (
        not isinstance(value, str)
        or value != value.lower()
        or value.endswith(".")
        or len(value) > 253
    ):
        raise ValueError(
            "DNS name must be canonical lowercase ASCII"
        )

    labels = value.split(".")

    if len(labels) < 2:
        raise ValueError("Fully qualified DNS name required")

    for label in labels:
        if not re.fullmatch(
            r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?",
            label,
        ):
            raise ValueError("Invalid DNS label")

    try:
        ip_address(value)
    except ValueError:
        return

    raise ValueError("IP address is not a DNS name")


def _validate_content(
    record_type: DNSRecordType,
    content: str,
) -> None:
    if record_type is DNSRecordType.CNAME:
        _validate_dns_name(content)
        return

    if record_type not in (
        DNSRecordType.A,
        DNSRecordType.AAAA,
    ):
        raise ValueError("Unsupported DNS record type")

    if "%" in content:
        raise ValueError("Scoped IP address is not allowed")

    address = ip_address(content)

    if (
        record_type is DNSRecordType.A
        and address.version != 4
    ):
        raise ValueError("A record requires IPv4")

    if (
        record_type is DNSRecordType.AAAA
        and address.version != 6
    ):
        raise ValueError("AAAA record requires IPv6")

    if content != str(address):
        raise ValueError("Canonical IP address required")

    if (
        address.is_unspecified
        or address.is_loopback
        or address.is_multicast
        or address.is_link_local
    ):
        raise ValueError("Unsafe DNS destination")


class DNSRecordSnapshot(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    zone_id: CloudflareIdentifier
    record_id: CloudflareIdentifier
    name: DNSName
    record_type: DNSRecordType
    content: DNSContent
    proxied: StrictBool
    ttl: TTL

    @model_validator(mode="after")
    def validate_record(self):
        _validate_dns_name(self.name)

        _validate_content(
            self.record_type,
            self.content,
        )

        if self.proxied and self.ttl != 1:
            raise ValueError(
                "Proxied records require automatic TTL"
            )

        if self.ttl != 1 and self.ttl < 30:
            raise ValueError("Invalid explicit TTL")

        if (
            self.record_type is DNSRecordType.CNAME
            and self.name == self.content
        ):
            raise ValueError("Self-referencing CNAME")

        return self


class CloudflareDNSRequest(BaseModel):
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

    zone_name: DNSName

    previous_record: DNSRecordSnapshot
    desired_record: DNSRecordSnapshot

    requested_at: AwareDatetime

    @model_validator(mode="after")
    def validate_request(self):
        operations = {
            self.operation_id,
            self.fencing_operation_id,
            self.promotion_operation_id,
            self.write_operation_id,
        }

        if len(operations) != 4:
            raise ValueError(
                "Recovery operation IDs must differ"
            )

        _validate_dns_name(self.zone_name)

        previous = self.previous_record
        desired = self.desired_record

        if not (
            previous.name == self.zone_name
            or previous.name.endswith(
                "." + self.zone_name
            )
        ):
            raise ValueError(
                "DNS record is outside the expected zone"
            )

        preserved_fields = (
            "zone_id",
            "record_id",
            "name",
            "record_type",
            "proxied",
            "ttl",
        )

        for field in preserved_fields:
            if (
                getattr(previous, field)
                != getattr(desired, field)
            ):
                raise ValueError(
                    f"DNS record field must be preserved: {field}"
                )

        if previous.content == desired.content:
            raise ValueError(
                "DNS destination must change"
            )

        return self


class CloudflareDNSExecutionResult(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: CloudflareDNSRequest
    status: CloudflareDNSExecutionStatus
    executor: Identifier
    completed_at: AwareDatetime
    reason: Reason

    observed_record: DNSRecordSnapshot | None = None

    api_success_confirmed: StrictBool = False
    update_confirmed: StrictBool = False

    evidence_reference: EvidenceReference | None = None

    @model_validator(mode="after")
    def validate_result(self):
        if self.completed_at < self.request.requested_at:
            raise ValueError(
                "Execution result predates request"
            )

        if self.status is CloudflareDNSExecutionStatus.UPDATED:
            if not (
                self.api_success_confirmed
                and self.update_confirmed
                and self.observed_record
                == self.request.desired_record
                and self.evidence_reference
            ):
                raise ValueError(
                    "Incomplete DNS update evidence"
                )

        elif self.update_confirmed:
            raise ValueError(
                "Nonupdated result cannot confirm update"
            )

        return self


class CloudflareDNSVerificationResult(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: CloudflareDNSRequest
    status: CloudflareDNSVerificationStatus
    verifier: Identifier
    checked_at: AwareDatetime
    reason: Reason

    observed_record: DNSRecordSnapshot | None = None

    independent_query_confirmed: StrictBool = False
    record_identity_confirmed: StrictBool = False
    desired_record_confirmed: StrictBool = False

    evidence_reference: EvidenceReference | None = None

    @model_validator(mode="after")
    def validate_result(self):
        if self.checked_at < self.request.requested_at:
            raise ValueError(
                "Verification result predates request"
            )

        observed = self.observed_record
        desired = self.request.desired_record

        if self.record_identity_confirmed:
            if observed is None:
                raise ValueError(
                    "Missing observed DNS record"
                )

            for field in (
                "zone_id",
                "record_id",
                "name",
                "record_type",
            ):
                if (
                    getattr(observed, field)
                    != getattr(desired, field)
                ):
                    raise ValueError(
                        "Observed DNS record identity mismatch"
                    )

        if self.desired_record_confirmed:
            if observed != desired:
                raise ValueError(
                    "Observed DNS configuration mismatch"
                )

        flags = (
            self.independent_query_confirmed,
            self.record_identity_confirmed,
            self.desired_record_confirmed,
        )

        if self.status is CloudflareDNSVerificationStatus.VERIFIED:
            if not (
                all(flags)
                and observed == desired
                and self.evidence_reference
            ):
                raise ValueError(
                    "Incomplete DNS verification evidence"
                )

        elif all(flags):
            raise ValueError(
                "Nonverified result cannot confirm all checks"
            )

        return self
