from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone

import pytest

from app.services.postgres_lineage_validation import (
    PostgresLineageError,
    ValidatedLineage,
    validate_lineage_pair,
)


IDENTITY = "123456789"


@pytest.fixture
def observations():
    now = datetime.now(timezone.utc)

    common = {
        "database": "coupon",
        "transaction_read_only": True,
        "system_identifier": IDENTITY,
        "server_port": 5432,
        "checkpoint_timeline": 1,
        "replication_authorized": False,
        "promotion_authorized": False,
        "started_at": (
            now - timedelta(seconds=2)
        ).isoformat(),
        "checked_at": (
            now - timedelta(seconds=1)
        ).isoformat(),
    }

    aws = dict(
        common,
        site="aws",
        in_recovery=False,
        server_address="192.0.2.10",
    )

    onprem = dict(
        common,
        site="onprem",
        in_recovery=True,
        server_address="192.0.2.20",
    )

    return aws, onprem


def validate(observations):
    aws, onprem = observations

    return validate_lineage_pair(
        aws=aws,
        onprem=onprem,
    )


def test_matching_lineage(observations):
    result = validate(observations)

    assert type(result) is ValidatedLineage
    assert result.system_identifier == IDENTITY
    assert result.aws_checked_at <= result.validated_at
    assert result.onprem_checked_at <= result.validated_at


def test_result_is_immutable(observations):
    result = validate(observations)

    with pytest.raises(FrozenInstanceError):
        result.system_identifier = "999"


def test_input_not_modified(observations):
    before = tuple(
        dict(value) for value in observations
    )

    validate(observations)

    assert observations == before


def test_mismatched_lineage(observations):
    observations[1]["system_identifier"] = "999"

    with pytest.raises(
        PostgresLineageError,
        match="CROSS_SITE_SYSTEM_IDENTIFIER_MISMATCH",
    ):
        validate(observations)


@pytest.mark.parametrize("value", [
    None,
    123,
    "",
    "0",
    "0123",
    "-1",
    "+1",
    " 123",
    "１２３",
    "18446744073709551616",
])
def test_invalid_identity(observations, value):
    observations[0]["system_identifier"] = value

    with pytest.raises(
        PostgresLineageError,
        match="INVALID_SYSTEM_IDENTIFIER",
    ):
        validate(observations)


def test_uint64_maximum(observations):
    for item in observations:
        item["system_identifier"] = (
            "18446744073709551615"
        )

    assert validate(
        observations
    ).system_identifier == "18446744073709551615"


@pytest.mark.parametrize(
    "index,field,value",
    [
        (0, "site", "onprem"),
        (1, "site", "aws"),
        (0, "database", "postgres"),
        (1, "database", "postgres"),
        (0, "in_recovery", True),
        (1, "in_recovery", False),
        (0, "in_recovery", 0),
        (1, "in_recovery", 1),
        (0, "transaction_read_only", False),
        (1, "transaction_read_only", 1),
        (0, "replication_authorized", True),
        (1, "promotion_authorized", True),
        (0, "server_address", ""),
        (1, "server_port", 0),
        (1, "server_port", True),
        (0, "checkpoint_timeline", 0),
        (1, "checkpoint_timeline", True),
    ],
)
def test_invalid_observation(
    observations,
    index,
    field,
    value,
):
    observations[index][field] = value

    with pytest.raises(PostgresLineageError):
        validate(observations)


@pytest.mark.parametrize("field", [
    "site",
    "database",
    "system_identifier",
    "in_recovery",
    "transaction_read_only",
    "replication_authorized",
    "promotion_authorized",
    "server_address",
    "server_port",
    "checkpoint_timeline",
    "started_at",
    "checked_at",
])
def test_missing_field(observations, field):
    del observations[1][field]

    with pytest.raises(PostgresLineageError):
        validate(observations)


def test_same_endpoint(observations):
    observations[1]["server_address"] = (
        observations[0]["server_address"]
    )

    with pytest.raises(
        PostgresLineageError,
        match="CROSS_SITE_ENDPOINT_AMBIGUOUS",
    ):
        validate(observations)


def test_stale_observation(observations):
    now = datetime.now(timezone.utc)

    observations[0]["started_at"] = (
        now - timedelta(seconds=40)
    ).isoformat()

    observations[0]["checked_at"] = (
        now - timedelta(seconds=39)
    ).isoformat()

    with pytest.raises(
        PostgresLineageError,
        match="OBSERVATION_STALE_OR_INVALID",
    ):
        validate(observations)


def test_future_observation(observations):
    observations[1]["checked_at"] = (
        datetime.now(timezone.utc)
        + timedelta(seconds=10)
    ).isoformat()

    with pytest.raises(PostgresLineageError):
        validate(observations)


def test_reversed_observation(observations):
    observations[0]["started_at"] = (
        datetime.now(timezone.utc)
    ).isoformat()

    with pytest.raises(PostgresLineageError):
        validate(observations)


def test_naive_timestamp(observations):
    observations[1]["checked_at"] = (
        datetime.now(timezone.utc)
        .replace(tzinfo=None)
        .isoformat()
    )

    with pytest.raises(
        PostgresLineageError,
        match="OBSERVATION_UTC_REQUIRED",
    ):
        validate(observations)


def test_invalid_timestamp(observations):
    observations[0]["started_at"] = "invalid"

    with pytest.raises(
        PostgresLineageError,
        match="INVALID_OBSERVATION_TIMESTAMP",
    ):
        validate(observations)


def test_missing_site_observation(observations):
    with pytest.raises(PostgresLineageError):
        validate_lineage_pair(
            aws=None,
            onprem=observations[1],
        )


def test_no_recovery_authority(observations):
    result = validate(observations)

    for name in (
        "fencing_authorized",
        "promotion_authorized",
        "write_authorized",
        "replication_authorized",
        "lock_release_authorized",
    ):
        assert not hasattr(result, name)
