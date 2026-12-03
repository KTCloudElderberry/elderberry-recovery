"""Append-only external service probe journal metadata.

This module performs no database or infrastructure access.
Recorded observations do not authorize recovery completion,
execution, retry, rollback, or lock release.
"""

from datetime import datetime, timedelta, timezone
import hashlib
import json
from typing import Annotated

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    model_validator,
)

from app.models.external_service_verification import (
    ExternalServiceProbeResult,
)

from app.models.recovery_execution_journal import (
    JournalOperation,
    RecoveryExecutionStage,
    SHA256,
)


PROBE_JOURNAL_HASH_VERSION = 1
MAX_PROBE_JOURNAL_ENTRIES = 64
MAX_PROBE_JOURNAL_BYTES = 8192

MAX_PROBE_DURATION = timedelta(seconds=30)
MAX_PROBE_RECORD_DELAY = timedelta(seconds=30)
MAX_SAFETY_AGE_AT_START = timedelta(seconds=30)


ProbeSequence = Annotated[
    StrictInt,
    Field(ge=1, le=MAX_PROBE_JOURNAL_ENTRIES),
]


def _utc_text(value: datetime) -> str:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise ValueError(
            "Timezone-aware timestamp required"
        )

    return value.astimezone(
        timezone.utc
    ).isoformat(timespec="microseconds")


def _canonical_bytes(payload: dict) -> bytes:
    return json.dumps(
        payload,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


class ExternalServiceProbeJournalEntry(BaseModel):
    """One immutable external service observation."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        revalidate_instances="always",
    )

    operation: JournalOperation
    sequence: ProbeSequence

    dispatch_recorded_at: AwareDatetime
    safety_checked_at: AwareDatetime
    recorded_at: AwareDatetime

    probe: ExternalServiceProbeResult

    previous_entry_sha256: SHA256 | None = None

    @model_validator(mode="after")
    def validate_entry(self):
        operation = self.operation
        probe = self.probe
        request = probe.request

        if operation.stage is not (
            RecoveryExecutionStage.EXTERNAL_SERVICE
        ):
            raise ValueError(
                "External service operation is required"
            )

        if (
            operation.event_id != request.event_id
            or operation.incident_id != request.incident_id
            or operation.operation_id != request.operation_id
            or operation.requested_at != request.requested_at
        ):
            raise ValueError(
                "Probe operation identity mismatch"
            )

        predecessors = (
            request.fencing_operation_id,
            request.promotion_operation_id,
            request.write_operation_id,
            request.dns_operation_id,
        )

        if (
            operation.predecessor_operation_ids
            != predecessors
        ):
            raise ValueError(
                "Probe predecessor identity mismatch"
            )

        if probe.provider.startswith("internal:"):
            raise ValueError(
                "Internal fallback is not a probe observation"
            )

        if probe.probe_id in {
            operation.event_id,
            operation.incident_id,
            operation.attempt_id,
            operation.operation_id,
            *predecessors,
        }:
            raise ValueError(
                "Probe identity conflicts with operation identity"
            )

        if not (
            operation.requested_at
            <= self.dispatch_recorded_at
            <= probe.started_at
            <= probe.checked_at
            <= self.recorded_at
        ):
            raise ValueError(
                "Invalid probe journal timestamp ordering"
            )

        if not (
            request.requested_at
            <= self.safety_checked_at
            <= probe.started_at
        ):
            raise ValueError(
                "Invalid probe safety timestamp"
            )

        if (
            probe.started_at - self.safety_checked_at
            > MAX_SAFETY_AGE_AT_START
        ):
            raise ValueError(
                "Probe safety metadata was stale at start"
            )

        if (
            probe.checked_at - probe.started_at
            > MAX_PROBE_DURATION
        ):
            raise ValueError(
                "Probe duration exceeds limit"
            )

        if (
            self.recorded_at - probe.checked_at
            > MAX_PROBE_RECORD_DELAY
        ):
            raise ValueError(
                "Probe recording delay exceeds limit"
            )

        deadline = (
            request.requested_at
            + timedelta(
                seconds=request.verification_window_seconds
            )
        )

        if probe.checked_at > deadline:
            raise ValueError(
                "Probe exceeded verification window"
            )

        if self.sequence == 1:
            if self.previous_entry_sha256 is not None:
                raise ValueError(
                    "Initial probe cannot have a predecessor hash"
                )
        elif self.previous_entry_sha256 is None:
            raise ValueError(
                "Previous probe entry hash is required"
            )

        if len(
            self.model_dump_json().encode("utf-8")
        ) > MAX_PROBE_JOURNAL_BYTES:
            raise ValueError(
                "Probe journal record exceeds size limit"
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


def calculate_probe_entry_sha256(
    entry: ExternalServiceProbeJournalEntry,
) -> str:
    """Calculate a versioned canonical metadata digest."""

    if type(entry) is not ExternalServiceProbeJournalEntry:
        raise TypeError(
            "ExternalServiceProbeJournalEntry is required"
        )

    entry = ExternalServiceProbeJournalEntry.model_validate(
        entry.model_dump(mode="python")
    )

    payload = entry.model_dump(mode="json")

    for name in (
        "dispatch_recorded_at",
        "safety_checked_at",
        "recorded_at",
    ):
        payload[name] = _utc_text(
            getattr(entry, name)
        )

    for name in (
        "requested_at",
        "lock_acquired_at",
    ):
        payload["operation"][name] = _utc_text(
            getattr(entry.operation, name)
        )

    for name in (
        "started_at",
        "checked_at",
    ):
        payload["probe"][name] = _utc_text(
            getattr(entry.probe, name)
        )

    payload["probe"]["request"]["requested_at"] = (
        _utc_text(entry.probe.request.requested_at)
    )

    document = {
        "hash_version": PROBE_JOURNAL_HASH_VERSION,
        "entry": payload,
    }

    return hashlib.sha256(
        _canonical_bytes(document)
    ).hexdigest()


def validate_probe_journal_history(
    entries: tuple[ExternalServiceProbeJournalEntry, ...],
) -> tuple[ExternalServiceProbeJournalEntry, ...]:
    """Validate complete ordered observation history.

    This validates metadata continuity only. Request digest,
    trusted provider identity, actual safety evidence and
    persistent recovery context require separate checks.
    """

    if type(entries) is not tuple:
        raise TypeError(
            "Probe journal history must be a tuple"
        )

    if len(entries) > MAX_PROBE_JOURNAL_ENTRIES:
        raise ValueError(
            "Probe journal history exceeds limit"
        )

    validated = []
    seen_ids = set()
    seen_references = set()

    for index, entry in enumerate(entries, start=1):
        if type(entry) is not ExternalServiceProbeJournalEntry:
            raise TypeError(
                "Invalid probe journal entry"
            )

        entry = (
            ExternalServiceProbeJournalEntry.model_validate(
                entry.model_dump(mode="python")
            )
        )

        if entry.sequence != index:
            raise ValueError(
                "Invalid probe journal sequence"
            )

        probe = entry.probe

        if probe.probe_id in seen_ids:
            raise ValueError(
                "Duplicate probe identifier"
            )

        seen_ids.add(probe.probe_id)

        reference = probe.evidence_reference

        if reference is not None:
            if reference in seen_references:
                raise ValueError(
                    "Duplicate probe evidence reference"
                )

            seen_references.add(reference)

        if validated:
            previous = validated[-1]
            first = validated[0]

            if (
                entry.operation != first.operation
                or probe.request != first.probe.request
                or probe.provider != first.probe.provider
                or entry.dispatch_recorded_at
                    != first.dispatch_recorded_at
            ):
                raise ValueError(
                    "Probe journal identity changed"
                )

            if (
                entry.previous_entry_sha256
                != calculate_probe_entry_sha256(previous)
            ):
                raise ValueError(
                    "Probe journal hash chain mismatch"
                )

            earliest_start = (
                previous.probe.checked_at
                + timedelta(
                    seconds=(
                        probe.request
                        .minimum_probe_interval_seconds
                    )
                )
            )

            if (
                probe.started_at < earliest_start
                or probe.started_at < previous.recorded_at
                or entry.recorded_at < previous.recorded_at
                or entry.safety_checked_at
                    < previous.safety_checked_at
            ):
                raise ValueError(
                    "Probe journal chronology mismatch"
                )

        validated.append(entry)

    return tuple(validated)
