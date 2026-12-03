"""CNPG promotion request and result metadata.

These models do not contact Kubernetes, change PostgreSQL
roles, authenticate infrastructure evidence, or grant
execution authority.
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

Reason = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=1024,
    ),
]

NamespaceName = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        max_length=63,
        pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$",
    ),
]

ClusterName = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        max_length=253,
        pattern=(
            r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?"
            r"([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
        ),
    ),
]


class CNPGPromotionExecutionStatus(str, Enum):
    REQUESTED = "REQUESTED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class CNPGPromotionVerificationStatus(str, Enum):
    VERIFIED = "VERIFIED"
    NOT_PROMOTED = "NOT_PROMOTED"
    UNKNOWN = "UNKNOWN"


class CNPGPromotionRequest(BaseModel):
    """Identify one promotion operation and its exact target."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    event_id: Identifier
    incident_id: Identifier
    operation_id: Identifier
    fencing_operation_id: Identifier

    kubernetes_cluster_id: TargetIdentifier
    namespace: NamespaceName
    cluster_name: ClusterName
    cluster_uid: Identifier

    requested_at: AwareDatetime

    @model_validator(mode="after")
    def validate_operation_identity(self):
        if self.operation_id == self.fencing_operation_id:
            raise ValueError(
                "Promotion and fencing operations must differ"
            )

        return self


class CNPGPromotionExecutionResult(BaseModel):
    """Record request submission, not completed promotion."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: CNPGPromotionRequest
    status: CNPGPromotionExecutionStatus
    executor: Identifier
    completed_at: AwareDatetime
    reason: Reason

    @model_validator(mode="after")
    def validate_execution_timestamps(self):
        if self.completed_at < self.request.requested_at:
            raise ValueError(
                "Execution result predates promotion request"
            )

        return self


class CNPGPromotionVerificationResult(BaseModel):
    """Represent independent promotion observation metadata.

    VERIFIED does not prove evidence authenticity or
    authorize database writes or DNS changes.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    request: CNPGPromotionRequest
    status: CNPGPromotionVerificationStatus
    verifier: Identifier
    checked_at: AwareDatetime
    reason: Reason

    observed_cluster_uid: Identifier | None = None
    observed_primary_instance: TargetIdentifier | None = None

    primary_role_confirmed: StrictBool = False
    operator_state_confirmed: StrictBool = False

    evidence_reference: TargetIdentifier | None = None

    @model_validator(mode="after")
    def validate_verification(self):
        if self.checked_at < self.request.requested_at:
            raise ValueError(
                "Verification predates promotion request"
            )

        if (
            self.observed_cluster_uid is not None
            and self.observed_cluster_uid
            != self.request.cluster_uid
        ):
            raise ValueError(
                "Observed CNPG cluster UID does not match request"
            )

        confirmed = (
            self.primary_role_confirmed
            and self.operator_state_confirmed
        )

        if (
            self.status
            == CNPGPromotionVerificationStatus.VERIFIED
        ):
            if not confirmed:
                raise ValueError(
                    "Verified promotion requires both confirmations"
                )

            if self.observed_cluster_uid is None:
                raise ValueError(
                    "Verified promotion requires observed cluster UID"
                )

            if self.observed_primary_instance is None:
                raise ValueError(
                    "Verified promotion requires primary identity"
                )

            if self.evidence_reference is None:
                raise ValueError(
                    "Verified promotion requires evidence reference"
                )

        elif confirmed:
            raise ValueError(
                "Unverified promotion cannot claim both confirmations"
            )

        return self
