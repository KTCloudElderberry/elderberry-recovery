"""Durable recovery execution journal metadata.

Journal records are not execution authorization.
No infrastructure or database access is performed here.
"""

from datetime import datetime
from enum import Enum
from typing import Annotated

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    StrictStr,
    field_validator,
    model_validator,
)


Identifier = Annotated[
    StrictStr,
    Field(min_length=1, max_length=128),
]

EvidenceReference = Annotated[
    StrictStr,
    Field(min_length=1, max_length=512),
]

Reason = Annotated[
    StrictStr,
    Field(min_length=1, max_length=1024),
]

SHA256 = Annotated[
    StrictStr,
    Field(pattern=r"^[0-9a-f]{64}$"),
]

Revision = Annotated[
    StrictInt,
    Field(ge=0, le=2147483647),
]


class RecoveryExecutionStage(str, Enum):
    PRIMARY_FENCING = "PRIMARY_FENCING"
    CNPG_PROMOTION = "CNPG_PROMOTION"
    POSTGRES_WRITE = "POSTGRES_WRITE"
    CLOUDFLARE_DNS = "CLOUDFLARE_DNS"
    EXTERNAL_SERVICE = "EXTERNAL_SERVICE"


STAGE_ORDER = (
    RecoveryExecutionStage.PRIMARY_FENCING,
    RecoveryExecutionStage.CNPG_PROMOTION,
    RecoveryExecutionStage.POSTGRES_WRITE,
    RecoveryExecutionStage.CLOUDFLARE_DNS,
    RecoveryExecutionStage.EXTERNAL_SERVICE,
)


class JournalStatus(str, Enum):
    INTENT_RECORDED = "INTENT_RECORDED"
    DISPATCHING = "DISPATCHING"
    RESULT_RECORDED = "RESULT_RECORDED"
    VERIFIED = "VERIFIED"
    MANUAL_ATTESTED = "MANUAL_ATTESTED"
    RECONCILE_REQUIRED = "RECONCILE_REQUIRED"
    HOLD = "HOLD"


class JournalExecutionOutcome(str, Enum):
    REQUESTED = "REQUESTED"
    COMMITTED = "COMMITTED"
    UPDATED = "UPDATED"
    PROBE_RECORDED = "PROBE_RECORDED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


SUCCESS_OUTCOMES = {
    RecoveryExecutionStage.PRIMARY_FENCING:
        JournalExecutionOutcome.REQUESTED,
    RecoveryExecutionStage.CNPG_PROMOTION:
        JournalExecutionOutcome.REQUESTED,
    RecoveryExecutionStage.POSTGRES_WRITE:
        JournalExecutionOutcome.COMMITTED,
    RecoveryExecutionStage.CLOUDFLARE_DNS:
        JournalExecutionOutcome.UPDATED,
    RecoveryExecutionStage.EXTERNAL_SERVICE:
        JournalExecutionOutcome.PROBE_RECORDED,
}


ALLOWED_TRANSITIONS = {
    JournalStatus.INTENT_RECORDED: frozenset({
        JournalStatus.MANUAL_ATTESTED,
        JournalStatus.DISPATCHING,
        JournalStatus.HOLD,
        JournalStatus.RECONCILE_REQUIRED,
    }),
    JournalStatus.DISPATCHING: frozenset({
        JournalStatus.RESULT_RECORDED,
        JournalStatus.RECONCILE_REQUIRED,
        JournalStatus.HOLD,
    }),
    JournalStatus.RESULT_RECORDED: frozenset({
        JournalStatus.VERIFIED,
        JournalStatus.RECONCILE_REQUIRED,
        JournalStatus.HOLD,
    }),
    JournalStatus.RECONCILE_REQUIRED: frozenset({
        JournalStatus.HOLD,
    }),
    JournalStatus.VERIFIED: frozenset(),
    JournalStatus.MANUAL_ATTESTED: frozenset(),
    JournalStatus.HOLD: frozenset(),
}


def _clean_text(value: str) -> str:
    if value != value.strip():
        raise ValueError("Unexpected surrounding whitespace")

    if not value.strip():
        raise ValueError("Empty text")

    if any(
        ord(char) < 32 or ord(char) == 127
        for char in value
    ):
        raise ValueError("Control characters are not allowed")

    return value


def _aware(value: datetime) -> bool:
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() is not None
    )


class JournalOperation(BaseModel):
    """Immutable identity for one stage operation."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        revalidate_instances="always",
    )

    event_id: Identifier
    incident_id: Identifier
    attempt_id: Identifier
    operation_id: Identifier

    stage: RecoveryExecutionStage

    predecessor_operation_ids: Annotated[
        tuple[Identifier, ...],
        Field(max_length=4),
    ] = ()

    request_sha256: SHA256

    lock_acquired_at: AwareDatetime
    requested_at: AwareDatetime

    @field_validator(
        "event_id",
        "incident_id",
        "attempt_id",
        "operation_id",
    )
    @classmethod
    def validate_identifier(cls, value):
        return _clean_text(value)

    @model_validator(mode="after")
    def validate_operation(self):
        if not isinstance(
            self.stage,
            RecoveryExecutionStage,
        ):
            raise ValueError("Invalid recovery stage")

        predecessors = self.predecessor_operation_ids

        for identifier in predecessors:
            _clean_text(identifier)

        expected_count = STAGE_ORDER.index(self.stage)

        if len(predecessors) != expected_count:
            raise ValueError(
                "Invalid predecessor operation count"
            )

        identities = (
            self.attempt_id,
            self.operation_id,
            *predecessors,
        )

        if len(set(identities)) != len(identities):
            raise ValueError(
                "Execution identities must be distinct"
            )

        if set(identities).intersection({
            self.event_id,
            self.incident_id,
        }):
            raise ValueError(
                "Execution identity conflicts with event identity"
            )

        if not _aware(self.lock_acquired_at):
            raise ValueError("Invalid lock timestamp")

        if not _aware(self.requested_at):
            raise ValueError("Invalid request timestamp")

        if self.requested_at < self.lock_acquired_at:
            raise ValueError(
                "Request predates lock acquisition"
            )

        return self


class JournalEntry(BaseModel):
    """Immutable snapshot of recorded operation metadata."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        revalidate_instances="always",
    )

    operation: JournalOperation

    status: JournalStatus
    revision: Revision = 0

    recorded_at: AwareDatetime

    outcome: JournalExecutionOutcome | None = None

    executor: Identifier | None = None
    execution_completed_at: AwareDatetime | None = None
    execution_evidence_reference: EvidenceReference | None = None

    verifier: Identifier | None = None
    verified_at: AwareDatetime | None = None
    verification_evidence_reference: EvidenceReference | None = None

    reason: Reason

    @field_validator(
        "executor",
        "verifier",
        "execution_evidence_reference",
        "verification_evidence_reference",
        "reason",
    )
    @classmethod
    def validate_text(cls, value):
        if value is None:
            return None

        return _clean_text(value)

    @model_validator(mode="after")
    def validate_entry(self):
        if not isinstance(self.status, JournalStatus):
            raise ValueError("Invalid journal status")

        if not _aware(self.recorded_at):
            raise ValueError("Invalid record timestamp")

        if self.recorded_at < self.operation.requested_at:
            raise ValueError("Record predates request")

        if self.status is JournalStatus.INTENT_RECORDED:
            if self.revision != 0:
                raise ValueError("Intent revision must be zero")
        elif self.revision < 1:
            raise ValueError("Invalid non-intent revision")

        execution_fields = (
            self.outcome,
            self.executor,
            self.execution_completed_at,
        )

        has_execution = all(
            value is not None
            for value in execution_fields
        )

        if (
            any(value is not None for value in execution_fields)
            and not has_execution
        ):
            raise ValueError("Incomplete execution metadata")

        if (
            self.execution_evidence_reference is not None
            and not has_execution
        ):
            raise ValueError("Execution evidence lacks result")

        if has_execution:
            allowed_outcomes = {
                SUCCESS_OUTCOMES[self.operation.stage],
                JournalExecutionOutcome.FAILED,
                JournalExecutionOutcome.UNKNOWN,
            }

            if self.outcome not in allowed_outcomes:
                raise ValueError(
                    "Outcome does not match recovery stage"
                )

            if not (
                self.operation.requested_at
                <= self.execution_completed_at
                <= self.recorded_at
            ):
                raise ValueError("Invalid execution timestamp")

        verification_fields = (
            self.verifier,
            self.verified_at,
            self.verification_evidence_reference,
        )

        has_verification = all(
            value is not None
            for value in verification_fields
        )

        if (
            any(value is not None for value in verification_fields)
            and not has_verification
        ):
            raise ValueError("Incomplete verification metadata")

        if self.status is JournalStatus.MANUAL_ATTESTED:
            if (
                self.operation.stage
                    is not RecoveryExecutionStage.PRIMARY_FENCING
                or self.revision != 1
                or has_execution
                or has_verification
            ):
                raise ValueError(
                    "Invalid administrator-attested fencing metadata"
                )

        if self.status in {
            JournalStatus.INTENT_RECORDED,
            JournalStatus.DISPATCHING,
        }:
            if has_execution or has_verification:
                raise ValueError(
                    "Premature result or verification metadata"
                )

        if self.status in {
            JournalStatus.RESULT_RECORDED,
            JournalStatus.VERIFIED,
        } and not has_execution:
            raise ValueError("Execution result is required")

        if self.status is JournalStatus.VERIFIED:
            if not has_verification:
                raise ValueError(
                    "Independent verification is required"
                )

            if self.outcome is not SUCCESS_OUTCOMES[
                self.operation.stage
            ]:
                raise ValueError(
                    "Execution outcome is not successful"
                )

            if self.executor == self.verifier:
                raise ValueError(
                    "Executor and verifier must differ"
                )

            if self.verifier.startswith("internal:"):
                raise ValueError(
                    "Internal fallback is not independent evidence"
                )

            if self.executor.startswith("internal:"):
                raise ValueError(
                    "Internal fallback is not execution evidence"
                )

            if not (
                self.execution_completed_at
                <= self.verified_at
                <= self.recorded_at
            ):
                raise ValueError(
                    "Invalid verification timestamp"
                )

            if (
                self.execution_evidence_reference
                == self.verification_evidence_reference
            ):
                raise ValueError(
                    "Verification evidence must be independent"
                )

        elif has_verification:
            raise ValueError(
                "Verification metadata requires VERIFIED status"
            )

        return self

    @property
    def execution_authorized(self) -> bool:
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
    def finalization_authorized(self) -> bool:
        return False

    @property
    def lock_release_allowed(self) -> bool:
        return False


def validate_journal_transition(
    previous: JournalEntry,
    current: JournalEntry,
) -> JournalEntry:
    """Validate metadata continuity, not execution authority."""

    if not isinstance(previous, JournalEntry):
        raise TypeError("Invalid previous journal entry")

    if not isinstance(current, JournalEntry):
        raise TypeError("Invalid current journal entry")

    previous = JournalEntry.model_validate(
        previous.model_dump()
    )

    current = JournalEntry.model_validate(
        current.model_dump()
    )

    if previous.operation != current.operation:
        raise ValueError("Operation identity changed")

    if current.revision != previous.revision + 1:
        raise ValueError("Invalid journal revision")

    if current.recorded_at < previous.recorded_at:
        raise ValueError("Journal timestamp moved backwards")

    if current.status not in ALLOWED_TRANSITIONS[
        previous.status
    ]:
        raise ValueError("Invalid journal state transition")

    execution_fields = (
        "outcome",
        "executor",
        "execution_completed_at",
        "execution_evidence_reference",
    )

    if previous.outcome is not None:
        for field in execution_fields:
            if getattr(previous, field) != getattr(current, field):
                raise ValueError(
                    "Recorded execution metadata changed"
                )

    elif current.outcome is not None:
        if current.status is not JournalStatus.RESULT_RECORDED:
            raise ValueError(
                "Result must be recorded explicitly"
            )

        if current.execution_completed_at < previous.recorded_at:
            raise ValueError(
                "Execution result predates dispatch record"
            )

    if current.status is JournalStatus.VERIFIED:
        if current.verified_at < previous.recorded_at:
            raise ValueError(
                "Verification predates recorded execution result"
            )

    return current
