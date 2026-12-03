"""Metadata models for PostgreSQL write verification.

These models do not establish database connections, execute SQL,
grant mutation authority, or authorize DNS changes.
"""

from enum import Enum
from typing import Annotated

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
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

TargetIdentifier = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=512,
    ),
]

SqlIdentifier = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        max_length=63,
        pattern=r"^[a-z_][a-z0-9_]*$",
    ),
]

ProbeToken = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=64,
        max_length=64,
        pattern=r"^[a-f0-9]{64}$",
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


class PostgresWriteExecutionStatus(str, Enum):
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class PostgresWriteVerificationStatus(str, Enum):
    VERIFIED = "VERIFIED"
    NOT_VERIFIED = "NOT_VERIFIED"
    UNKNOWN = "UNKNOWN"


class PostgresWriteRequest(BaseModel):
    """Identity of a single write verification operation."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    event_id: Identifier
    incident_id: Identifier
    operation_id: Identifier
    promotion_operation_id: Identifier
    fencing_operation_id: Identifier

    kubernetes_cluster_id: TargetIdentifier
    namespace: Identifier
    cluster_name: Identifier
    cluster_uid: Identifier
    primary_instance: TargetIdentifier

    database_target_id: TargetIdentifier
    database_name: SqlIdentifier
    probe_schema: SqlIdentifier
    probe_table: SqlIdentifier
    probe_token: ProbeToken

    requested_at: AwareDatetime

    @model_validator(mode="after")
    def validate_operation_identities(self):
        operation_ids = {
            self.operation_id,
            self.promotion_operation_id,
            self.fencing_operation_id,
        }

        if len(operation_ids) != 3:
            raise ValueError(
                "Write, promotion and fencing operation IDs must differ"
            )

        return self


class PostgresWriteExecutionResult(BaseModel):
    """Execution metadata, not independent write verification."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: PostgresWriteRequest
    status: PostgresWriteExecutionStatus
    executor: Identifier
    completed_at: AwareDatetime
    reason: Reason

    observed_database_target_id: TargetIdentifier | None = None
    observed_primary_instance: TargetIdentifier | None = None

    primary_role_confirmed: StrictBool = False
    writable_transaction_confirmed: StrictBool = False
    insert_confirmed: StrictBool = False
    commit_confirmed: StrictBool = False

    evidence_reference: TargetIdentifier | None = None

    @model_validator(mode="after")
    def validate_execution_result(self):
        if self.completed_at < self.request.requested_at:
            raise ValueError(
                "Execution completion predates request"
            )

        if (
            self.observed_database_target_id is not None
            and self.observed_database_target_id
            != self.request.database_target_id
        ):
            raise ValueError("Database target mismatch")

        if (
            self.observed_primary_instance is not None
            and self.observed_primary_instance
            != self.request.primary_instance
        ):
            raise ValueError("Primary instance mismatch")

        if self.status is PostgresWriteExecutionStatus.COMMITTED:
            if not all((
                self.primary_role_confirmed,
                self.writable_transaction_confirmed,
                self.insert_confirmed,
                self.commit_confirmed,
            )):
                raise ValueError(
                    "Committed execution requires all confirmations"
                )

            if not all((
                self.observed_database_target_id,
                self.observed_primary_instance,
                self.evidence_reference,
            )):
                raise ValueError(
                    "Committed execution requires target evidence"
                )

        elif self.commit_confirmed:
            raise ValueError(
                "Unconfirmed execution cannot claim confirmed commit"
            )

        return self


class PostgresWriteVerificationResult(BaseModel):
    """Independent observation of persisted verification data."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: PostgresWriteRequest
    status: PostgresWriteVerificationStatus
    verifier: Identifier
    checked_at: AwareDatetime
    reason: Reason

    observed_database_target_id: TargetIdentifier | None = None
    observed_primary_instance: TargetIdentifier | None = None
    observed_operation_id: Identifier | None = None
    observed_probe_token: ProbeToken | None = None

    primary_role_confirmed: StrictBool = False
    independent_connection_confirmed: StrictBool = False
    persisted_record_confirmed: StrictBool = False

    evidence_reference: TargetIdentifier | None = None

    @model_validator(mode="after")
    def validate_verification_result(self):
        if self.checked_at < self.request.requested_at:
            raise ValueError(
                "Verification predates request"
            )

        observed_values = (
            (
                self.observed_database_target_id,
                self.request.database_target_id,
            ),
            (
                self.observed_primary_instance,
                self.request.primary_instance,
            ),
            (
                self.observed_operation_id,
                self.request.operation_id,
            ),
            (
                self.observed_probe_token,
                self.request.probe_token,
            ),
        )

        if any(
            observed is not None and observed != expected
            for observed, expected in observed_values
        ):
            raise ValueError(
                "Observed verification identity mismatch"
            )

        confirmations = (
            self.primary_role_confirmed,
            self.independent_connection_confirmed,
            self.persisted_record_confirmed,
        )

        if self.status is PostgresWriteVerificationStatus.VERIFIED:
            if not all(confirmations):
                raise ValueError(
                    "Verified result requires all confirmations"
                )

            if not all(
                observed is not None
                for observed, _ in observed_values
            ):
                raise ValueError(
                    "Verified result requires complete observed identity"
                )

            if not self.evidence_reference:
                raise ValueError(
                    "Verified result requires evidence reference"
                )

        elif all(confirmations):
            raise ValueError(
                "Unverified result cannot claim all confirmations"
            )

        return self
