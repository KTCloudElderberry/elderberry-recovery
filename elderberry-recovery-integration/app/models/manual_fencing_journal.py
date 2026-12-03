"""Administrator-attested fencing journal evidence.

This is not an AWS execution receipt or independent
persistent fencing verification.
"""

from typing import Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    StrictBool,
    model_validator,
)

from app.models.recovery_execution_journal import (
    Identifier,
    JournalOperation,
    RecoveryExecutionStage,
)


class ManualFencingJournalEvidence(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        revalidate_instances="always",
    )

    operation: JournalOperation

    baseline_id: Identifier
    evidence_id: Identifier

    authority: Literal[
        "ADMINISTRATOR_ATTESTATION"
    ] = "ADMINISTRATOR_ATTESTATION"

    confirmed_at: AwareDatetime
    observed_at: AwareDatetime
    recorded_at: AwareDatetime

    write_block_confirmed: StrictBool
    replacement_prevention_confirmed: StrictBool
    alternative_compute_isolated: StrictBool
    continued_fencing_confirmed: StrictBool

    aws_checks_complete: StrictBool
    historical_wal_satisfied: StrictBool

    independently_verified: Literal[False] = False

    @model_validator(mode="after")
    def validate_evidence(self):

        if (
            self.operation.stage
            is not RecoveryExecutionStage.PRIMARY_FENCING
        ):
            raise ValueError("Manual fencing stage required")

        if self.operation.predecessor_operation_ids:
            raise ValueError("Unexpected fencing predecessor")

        for value in (
            self.baseline_id,
            self.evidence_id,
        ):
            if (
                value != value.strip()
                or not value.strip()
                or any(
                    ord(char) < 32 or ord(char) == 127
                    for char in value
                )
            ):
                raise ValueError("Invalid evidence identifier")

        if self.baseline_id == self.evidence_id:
            raise ValueError("Evidence identities must differ")

        if not all(
            value is True
            for value in (
                self.write_block_confirmed,
                self.replacement_prevention_confirmed,
                self.alternative_compute_isolated,
                self.continued_fencing_confirmed,
                self.aws_checks_complete,
                self.historical_wal_satisfied,
            )
        ):
            raise ValueError("Manual fencing evidence incomplete")

        if self.independently_verified is not False:
            raise ValueError(
                "Independent verification cannot be claimed"
            )

        if not (
            self.operation.lock_acquired_at
            <= self.confirmed_at
            <= self.observed_at
            <= self.recorded_at
        ):
            raise ValueError("Invalid evidence chronology")

        if self.operation.requested_at > self.recorded_at:
            raise ValueError("Record predates journal request")

        if not (
            0 <= (
                self.recorded_at - self.observed_at
            ).total_seconds() <= 30
        ):
            raise ValueError("Stale fencing evidence")

        return self

    @property
    def execution_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def next_stage_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False
