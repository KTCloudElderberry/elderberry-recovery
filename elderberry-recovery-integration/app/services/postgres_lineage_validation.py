"""Validate read-only PostgreSQL lineage observations.

This module does not collect infrastructure data,
authorize recovery, or persist trusted evidence.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


MAX_OBSERVATION_AGE = timedelta(seconds=30)
MAX_OBSERVATION_DURATION = timedelta(seconds=30)


class PostgresLineageError(PermissionError):
    pass


def _timestamp(value):
    if type(value) is not str:
        raise PostgresLineageError(
            "INVALID_OBSERVATION_TIMESTAMP"
        )

    try:
        result = datetime.fromisoformat(value)
    except ValueError as exc:
        raise PostgresLineageError(
            "INVALID_OBSERVATION_TIMESTAMP"
        ) from exc

    if (
        result.tzinfo is None
        or result.utcoffset() != timedelta(0)
    ):
        raise PostgresLineageError(
            "OBSERVATION_UTC_REQUIRED"
        )

    return result


def _identifier(value):
    if (
        type(value) is not str
        or not value.isascii()
        or not value.isdecimal()
        or len(value) > 20
        or value.startswith("0")
        or not 0 < int(value) <= 2**64 - 1
    ):
        raise PostgresLineageError(
            "INVALID_SYSTEM_IDENTIFIER"
        )

    return value


@dataclass(frozen=True)
class ValidatedLineage:
    system_identifier: str
    aws_checked_at: datetime
    onprem_checked_at: datetime
    validated_at: datetime


def _validate_observation(
    observation,
    *,
    site,
    standby,
    now,
):
    if type(observation) is not dict:
        raise PostgresLineageError(
            "INVALID_OBSERVATION"
        )

    if (
        observation.get("site") != site
        or observation.get("database") != "coupon"
        or observation.get("in_recovery") is not standby
        or observation.get(
            "transaction_read_only"
        ) is not True
    ):
        raise PostgresLineageError(
            "OBSERVATION_IDENTITY_MISMATCH"
        )

    if (
        observation.get(
            "replication_authorized"
        ) is not False
        or observation.get(
            "promotion_authorized"
        ) is not False
    ):
        raise PostgresLineageError(
            "OBSERVATION_AUTHORITY_INVALID"
        )

    address = observation.get("server_address")
    port = observation.get("server_port")

    if (
        type(address) is not str
        or not address.strip()
        or type(port) is not int
        or not 1 <= port <= 65535
    ):
        raise PostgresLineageError(
            "SERVER_IDENTITY_UNAVAILABLE"
        )

    identity = _identifier(
        observation.get("system_identifier")
    )

    started = _timestamp(
        observation.get("started_at")
    )

    checked = _timestamp(
        observation.get("checked_at")
    )

    if not (
        started <= checked <= now
        and checked - started
            <= MAX_OBSERVATION_DURATION
        and now - started
            <= MAX_OBSERVATION_AGE
    ):
        raise PostgresLineageError(
            "OBSERVATION_STALE_OR_INVALID"
        )

    timeline = observation.get(
        "checkpoint_timeline"
    )

    if (
        type(timeline) is not int
        or not 1 <= timeline <= 2**32 - 1
    ):
        raise PostgresLineageError(
            "INVALID_CHECKPOINT_TIMELINE"
        )

    return identity, started, checked


def validate_lineage_pair(
    *,
    aws,
    onprem,
):
    """Validate a fresh pair without granting authority."""

    now = datetime.now(timezone.utc)

    aws_id, aws_started, aws_checked = (
        _validate_observation(
            aws,
            site="aws",
            standby=False,
            now=now,
        )
    )

    onprem_id, onprem_started, onprem_checked = (
        _validate_observation(
            onprem,
            site="onprem",
            standby=True,
            now=now,
        )
    )

    if aws_id != onprem_id:
        raise PostgresLineageError(
            "CROSS_SITE_SYSTEM_IDENTIFIER_MISMATCH"
        )

    if (
        aws["server_address"],
        aws["server_port"],
    ) == (
        onprem["server_address"],
        onprem["server_port"],
    ):
        raise PostgresLineageError(
            "CROSS_SITE_ENDPOINT_AMBIGUOUS"
        )

    if (
        max(aws_checked, onprem_checked)
        - min(aws_started, onprem_started)
        > MAX_OBSERVATION_DURATION
    ):
        raise PostgresLineageError(
            "CROSS_SITE_OBSERVATION_WINDOW_EXPIRED"
        )

    return ValidatedLineage(
        system_identifier=aws_id,
        aws_checked_at=aws_checked,
        onprem_checked_at=onprem_checked,
        validated_at=now,
    )
