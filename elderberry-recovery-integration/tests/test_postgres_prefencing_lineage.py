from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
import time

import pytest

from test_postgres_lineage_repository import (
    context,
    record,
    TARGET,
)

from test_postgres_lineage_validation import (
    observations,
    IDENTITY,
)

from app.services.postgres_prefencing_lineage import (
    PreFencingLineageError,
    PreFencingLineageMatch,
    PreFencingLineageValidator,
)


@pytest.fixture
def prefencing(context, observations):
    repository, connection, lock, _ = context

    baseline = record(context, observations)

    acquired = datetime.now(timezone.utc)

    current = dict(observations[1])

    current["started_at"] = acquired.isoformat()

    current["checked_at"] = (
        datetime.now(timezone.utc).isoformat()
    )

    validator = PreFencingLineageValidator(
        repository=repository,
        max_baseline_age_seconds=300,
    )

    return {
        "repository": repository,
        "connection": connection,
        "lock": lock,
        "baseline": baseline,
        "validator": validator,
        "arguments": {
            "baseline_id": baseline.baseline_id,
            **TARGET,
            "lock_acquired_at": acquired,
            "onprem": current,
        },
    }


def validate(data, **changes):
    arguments = dict(data["arguments"])
    arguments.update(changes)

    return data["validator"].validate(
        **arguments
    )


def snapshot(data):
    return tuple(
        data["connection"].iterdump()
    )


def test_matching_durable_lineage(prefencing):
    result = validate(prefencing)

    assert type(result) is PreFencingLineageMatch

    assert result.system_identifier == IDENTITY

    assert result.baseline_id == (
        prefencing["baseline"].baseline_id
    )

    assert (
        result.lock_acquired_at
        <= result.observed_at
        <= result.validated_at
    )


def test_read_only_validation(prefencing):
    before = snapshot(prefencing)

    validate(prefencing)

    assert snapshot(prefencing) == before

    assert not prefencing[
        "connection"
    ].in_transaction

    prefencing["lock"].assert_owned()


def test_result_immutable(prefencing):
    result = validate(prefencing)

    with pytest.raises(FrozenInstanceError):
        result.system_identifier = "999"


def test_no_recovery_authority(prefencing):
    result = validate(prefencing)

    for field in (
        "fencing_authorized",
        "promotion_authorized",
        "write_authorized",
        "lock_release_authorized",
    ):
        assert not hasattr(result, field)


@pytest.mark.parametrize("value", [
    None, 0, -1, True, "300", 1.5, 86401,
])
def test_invalid_age_policy(prefencing, value):
    with pytest.raises(
        PreFencingLineageError,
        match="INVALID_BASELINE_AGE_POLICY",
    ):
        PreFencingLineageValidator(
            repository=prefencing["repository"],
            max_baseline_age_seconds=value,
        )


def test_invalid_repository():
    with pytest.raises(
        PreFencingLineageError,
        match="INVALID_LINEAGE_REPOSITORY",
    ):
        PreFencingLineageValidator(
            repository=object(),
            max_baseline_age_seconds=300,
        )


def test_expired_baseline(prefencing):
    prefencing["validator"] = (
        PreFencingLineageValidator(
            repository=prefencing["repository"],
            max_baseline_age_seconds=1,
        )
    )

    before = snapshot(prefencing)

    with pytest.raises(
        PreFencingLineageError,
        match="LINEAGE_BASELINE_EXPIRED",
    ):
        validate(prefencing)

    assert snapshot(prefencing) == before


def test_missing_baseline(prefencing):
    with pytest.raises(
        PermissionError,
        match="LINEAGE_BASELINE_UNAVAILABLE",
    ):
        validate(
            prefencing,
            baseline_id="missing",
        )


@pytest.mark.parametrize("field", tuple(TARGET))
def test_wrong_target(prefencing, field):
    with pytest.raises(
        PermissionError,
        match="LINEAGE_TARGET_MISMATCH",
    ):
        validate(
            prefencing,
            **{field: "wrong-target"},
        )


def test_wrong_system_identifier(prefencing):
    current = dict(
        prefencing["arguments"]["onprem"]
    )

    current["system_identifier"] = "999"

    before = snapshot(prefencing)

    with pytest.raises(
        PreFencingLineageError,
        match=(
            "PREFENCING_SYSTEM_IDENTIFIER_MISMATCH"
        ),
    ):
        validate(prefencing, onprem=current)

    assert snapshot(prefencing) == before


@pytest.mark.parametrize(
    "field,value",
    [
        ("site", "aws"),
        ("database", "postgres"),
        ("in_recovery", False),
        ("transaction_read_only", False),
        ("promotion_authorized", True),
        ("replication_authorized", True),
        ("system_identifier", "0"),
    ],
)
def test_invalid_current_observation(
    prefencing, field, value,
):
    current = dict(
        prefencing["arguments"]["onprem"]
    )

    current[field] = value

    with pytest.raises(PermissionError):
        validate(prefencing, onprem=current)


def test_missing_observation(prefencing):
    with pytest.raises(PermissionError):
        validate(prefencing, onprem=None)


def test_observation_before_lock(prefencing):
    current = dict(
        prefencing["arguments"]["onprem"]
    )

    current["started_at"] = (
        prefencing["arguments"]["lock_acquired_at"]
        - timedelta(microseconds=1)
    ).isoformat()

    with pytest.raises(
        PreFencingLineageError,
        match="OBSERVATION_PRECEDES_RECOVERY_LOCK",
    ):
        validate(prefencing, onprem=current)


def test_baseline_not_preincident(prefencing):
    acquired = datetime.fromisoformat(
        prefencing["baseline"].recorded_at
    )

    with pytest.raises(
        PreFencingLineageError,
        match="BASELINE_NOT_PREINCIDENT",
    ):
        validate(
            prefencing,
            lock_acquired_at=acquired,
        )


@pytest.mark.parametrize("value", [
    None,
    "invalid",
    datetime.now(),
    datetime.now(timezone.utc)
        + timedelta(days=1),
])
def test_invalid_lock_timestamp(
    prefencing, value,
):
    with pytest.raises(
        PreFencingLineageError,
        match="INVALID_RECOVERY_LOCK_TIMESTAMP",
    ):
        validate(
            prefencing,
            lock_acquired_at=value,
        )


def test_stale_current_observation(prefencing):
    current = dict(
        prefencing["arguments"]["onprem"]
    )

    now = datetime.now(timezone.utc)

    current["started_at"] = (
        now - timedelta(seconds=40)
    ).isoformat()

    current["checked_at"] = (
        now - timedelta(seconds=39)
    ).isoformat()

    with pytest.raises(
        PermissionError,
        match="OBSERVATION_STALE_OR_INVALID",
    ):
        validate(prefencing, onprem=current)


def test_future_current_observation(prefencing):
    current = dict(
        prefencing["arguments"]["onprem"]
    )

    current["checked_at"] = (
        datetime.now(timezone.utc)
        + timedelta(seconds=10)
    ).isoformat()

    with pytest.raises(PermissionError):
        validate(prefencing, onprem=current)


def test_explicit_baseline_selection(
    prefencing, observations,
):
    repository = prefencing["repository"]

    for observation in observations:
        observation["system_identifier"] = "999"

    second = repository.record_pair(
        aws=observations[0],
        onprem=observations[1],
        **TARGET,
    )

    assert second.baseline_id != (
        prefencing["baseline"].baseline_id
    )

    result = validate(prefencing)

    assert result.system_identifier == IDENTITY

    assert result.baseline_id != second.baseline_id


def test_active_transaction_blocked(prefencing):
    connection = prefencing["connection"]

    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match=r"^Idle connection required$",
        ):
            validate(prefencing)

        assert connection.in_transaction

    finally:
        connection.rollback()
