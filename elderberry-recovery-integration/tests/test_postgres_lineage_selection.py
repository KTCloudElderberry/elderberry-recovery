from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.db.postgres_lineage_repository import (
    PostgresLineageRepositoryError,
    UPDATE_SQL,
)

from app.services.postgres_lineage_selection import (
    LineageSelectionError,
    select_lineage_baseline,
)

from test_postgres_lineage_repository import (
    context,
    record,
    TARGET,
)

from test_postgres_lineage_validation import (
    observations,
)


def timestamp():
    return datetime.now(timezone.utc)


def arguments(context, **changes):
    now = timestamp().isoformat()

    result = {
        "connection": context[1],
        "process_lock": context[2],
        **TARGET,
        "detected_at": now,
        "received_at": now,
        "lock_acquired_at": now,
    }

    result.update(changes)
    return result


def test_select_latest(context, observations):
    first = record(context, observations)
    second = record(context, observations)

    assert first != second

    assert select_lineage_baseline(
        **arguments(context)
    ) == second


def test_no_baseline(context):
    with pytest.raises(
        LineageSelectionError,
        match="ELIGIBLE_LINEAGE_BASELINE_UNAVAILABLE",
    ):
        select_lineage_baseline(
            **arguments(context, max_baseline_age_seconds=60)
        )


def test_post_detection_excluded(
    context, observations,
):
    first = record(context, observations)

    detected = timestamp().isoformat()

    second = record(context, observations)

    assert first != second

    selected = select_lineage_baseline(
        **arguments(
            context,
            detected_at=detected,
        )
    )

    assert selected == first


def test_equal_detection_excluded(
    context, observations,
):
    baseline = record(context, observations)

    with pytest.raises(LineageSelectionError):
        select_lineage_baseline(
            **arguments(
                context,
                detected_at=baseline.recorded_at,
            )
        )


@pytest.mark.parametrize("field", tuple(TARGET))
def test_wrong_target(
    context, observations, field,
):
    record(context, observations)

    with pytest.raises(LineageSelectionError):
        select_lineage_baseline(
            **arguments(
                context,
                **{field: "different-target"},
            )
        )


@pytest.mark.parametrize("value", [
    None, "", "invalid", 123,
    "2026-11-30T01:00:00",
])
@pytest.mark.parametrize("field", [
    "detected_at",
    "received_at",
    "lock_acquired_at",
])
def test_invalid_timestamp(
    context, field, value,
):
    with pytest.raises(LineageSelectionError):
        select_lineage_baseline(
            **arguments(
                context,
                **{field: value},
            )
        )


@pytest.mark.parametrize("value", [
    True, False, 0, -1, 601,
    None, "60", 60.0,
])
def test_invalid_age(context, value):
    with pytest.raises(LineageSelectionError):
        select_lineage_baseline(
            **arguments(
                context,
                max_baseline_age_seconds=value,
            )
        )


def test_future_detection(context):
    future = (
        timestamp() + timedelta(seconds=10)
    ).isoformat()

    with pytest.raises(LineageSelectionError):
        select_lineage_baseline(
            **arguments(
                context,
                detected_at=future,
            )
        )


def test_future_lock(context):
    future = (
        timestamp() + timedelta(seconds=10)
    ).isoformat()

    with pytest.raises(LineageSelectionError):
        select_lineage_baseline(
            **arguments(
                context,
                lock_acquired_at=future,
            )
        )


def test_expired_detection(context):
    old = (
        timestamp() - timedelta(seconds=61)
    ).isoformat()

    with pytest.raises(
        LineageSelectionError,
        match="DETECTION_WINDOW_EXPIRED",
    ):
        select_lineage_baseline(
            **arguments(
                context,
                detected_at=old,
                max_baseline_age_seconds=60,
            )
        )


def test_received_before_detected(context):
    old = (
        timestamp() - timedelta(seconds=1)
    ).isoformat()

    with pytest.raises(LineageSelectionError):
        select_lineage_baseline(
            **arguments(
                context,
                received_at=old,
            )
        )


def test_stale_baseline(context, observations):
    baseline = record(context, observations)

    old = (
        timestamp() - timedelta(seconds=90)
    ).isoformat()

    stale = replace(
        baseline,
        aws_checked_at=old,
        onprem_checked_at=old,
        validated_at=old,
        recorded_at=old,
    )

    connection = context[1]

    connection.execute(
        "DROP TRIGGER recovery_lineage_no_update"
    )

    connection.execute(
        """
        UPDATE recovery_postgres_lineage_baselines
        SET payload_json = ?, payload_sha256 = ?
        WHERE baseline_id = ?
        """,
        (
            stale.canonical_json(),
            stale.digest(),
            stale.baseline_id,
        ),
    )

    connection.execute(UPDATE_SQL)
    connection.commit()

    with pytest.raises(
        LineageSelectionError,
        match="ELIGIBLE_LINEAGE_BASELINE_UNAVAILABLE",
    ):
        select_lineage_baseline(
            **arguments(context, max_baseline_age_seconds=60)
        )


def test_corrupt_candidate_blocks_selection(
    context, observations,
):
    first = record(context, observations)
    record(context, observations)

    connection = context[1]

    connection.execute(
        "DROP TRIGGER recovery_lineage_no_update"
    )

    connection.execute(
        """
        UPDATE recovery_postgres_lineage_baselines
        SET payload_json = '{}'
        WHERE baseline_id = ?
        """,
        (first.baseline_id,),
    )

    connection.execute(UPDATE_SQL)
    connection.commit()

    with pytest.raises(
        PostgresLineageRepositoryError,
        match="LINEAGE_DIGEST_MISMATCH",
    ):
        select_lineage_baseline(
            **arguments(context)
        )


def test_schema_tamper(
    context, observations,
):
    record(context, observations)

    context[1].execute(
        "DROP TRIGGER recovery_lineage_no_delete"
    )

    with pytest.raises(
        PostgresLineageRepositoryError,
        match="LINEAGE_SCHEMA_MISMATCH",
    ):
        select_lineage_baseline(
            **arguments(context)
        )


def test_read_only(context, observations):
    baseline = record(context, observations)

    connection = context[1]
    before = tuple(connection.iterdump())

    assert select_lineage_baseline(
        **arguments(context)
    ) == baseline

    assert tuple(connection.iterdump()) == before
    assert not connection.in_transaction

    context[2].assert_owned()


def test_active_transaction(
    context, observations,
):
    record(context, observations)

    connection = context[1]
    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match="Idle connection required",
        ):
            select_lineage_baseline(
                **arguments(context)
            )

        assert connection.in_transaction

    finally:
        connection.rollback()


def test_foreign_keys_required(
    context, observations,
):
    record(context, observations)

    context[1].execute(
        "PRAGMA foreign_keys=OFF"
    )

    with pytest.raises(PermissionError):
        select_lineage_baseline(
            **arguments(context)
        )


def test_no_execution_authority(
    context, observations,
):
    record(context, observations)

    selected = select_lineage_baseline(
        **arguments(context)
    )

    for field in (
        "fencing_authorized",
        "promotion_authorized",
        "dispatch_authorized",
        "retry_authorized",
        "lock_release_authorized",
    ):
        assert not hasattr(selected, field)


@pytest.mark.parametrize("age", [61, 600])
def test_extended_age_policy(context, observations, age):
    baseline = record(context, observations)

    assert select_lineage_baseline(
        **arguments(
            context,
            max_baseline_age_seconds=age,
        )
    ) == baseline


def test_default_detection_window_expired(context):
    old = (
        timestamp() - timedelta(seconds=601)
    ).isoformat()

    with pytest.raises(
        LineageSelectionError,
        match="DETECTION_WINDOW_EXPIRED",
    ):
        select_lineage_baseline(
            **arguments(context, detected_at=old)
        )
