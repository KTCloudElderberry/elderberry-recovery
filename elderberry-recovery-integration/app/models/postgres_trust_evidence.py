"""Immutable pre-fencing PostgreSQL identity evidence."""

from dataclasses import dataclass, fields
from datetime import datetime, timezone
import hashlib
import json


def validate_identifier(value):
    if (
        type(value) is not str
        or not value
        or len(value) > 512
        or value != value.strip()
        or any(ord(char) < 33 for char in value)
    ):
        raise ValueError("Invalid evidence identifier")

    return value


def validate_system_identifier(value):
    if (
        type(value) is not str
        or not value.isascii()
        or not value.isdecimal()
        or len(value) > 20
        or not 0 < int(value) <= 18446744073709551615
        or str(int(value)) != value
    ):
        raise ValueError("Invalid PostgreSQL system identifier")

    return value


def validate_timestamp(value):
    if (
        type(value) is not datetime
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise ValueError("Timezone-aware timestamp required")

    return value.astimezone(timezone.utc)


@dataclass(frozen=True)
class PostgresTrustEvidence:
    event_id: str
    incident_id: str
    attempt_id: str
    fencing_operation_id: str
    lock_acquired_at: datetime
    cluster_uid: str
    database_target_id: str
    system_identifier: str
    observed_at: datetime
    recorded_at: datetime
    evidence_reference: str

    def __post_init__(self):
        for name in (
            "event_id",
            "incident_id",
            "attempt_id",
            "fencing_operation_id",
            "cluster_uid",
            "database_target_id",
            "evidence_reference",
        ):
            validate_identifier(getattr(self, name))

        validate_system_identifier(self.system_identifier)

        for name in (
            "lock_acquired_at",
            "observed_at",
            "recorded_at",
        ):
            object.__setattr__(
                self,
                name,
                validate_timestamp(getattr(self, name)),
            )

        if not (
            self.lock_acquired_at
            <= self.observed_at
            <= self.recorded_at
        ):
            raise ValueError("Invalid trust evidence chronology")

    def canonical_json(self):
        payload = {}

        for field in fields(self):
            value = getattr(self, field.name)

            if type(value) is datetime:
                value = value.isoformat()

            payload[field.name] = value

        return json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )

    def digest(self):
        return hashlib.sha256(
            self.canonical_json().encode("utf-8")
        ).hexdigest()

    @classmethod
    def from_json(cls, payload):
        if type(payload) is not str:
            raise TypeError("Invalid evidence payload")

        values = json.loads(payload)

        if type(values) is not dict:
            raise ValueError("Invalid evidence object")

        if set(values) != {
            field.name for field in fields(cls)
        }:
            raise ValueError("Invalid evidence fields")

        for name in (
            "lock_acquired_at",
            "observed_at",
            "recorded_at",
        ):
            values[name] = datetime.fromisoformat(
                values[name]
            )

        evidence = cls(**values)

        if evidence.canonical_json() != payload:
            raise ValueError("Noncanonical evidence payload")

        return evidence
