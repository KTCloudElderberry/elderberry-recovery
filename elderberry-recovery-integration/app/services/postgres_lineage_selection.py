"""Read-only lineage baseline selection.

Selection does not establish fencing, promotion,
dispatch or lock release authority.
"""

from datetime import datetime, timedelta, timezone

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
    PostgresLineageRepositoryError,
    _text,
)


class LineageSelectionError(PermissionError):
    pass


def _aware_timestamp(value):
    if type(value) is not str:
        raise LineageSelectionError(
            "INVALID_SELECTION_TIMESTAMP"
        )

    try:
        result = datetime.fromisoformat(value)
    except ValueError as exc:
        raise LineageSelectionError(
            "INVALID_SELECTION_TIMESTAMP"
        ) from exc

    if (
        result.tzinfo is None
        or result.utcoffset() is None
    ):
        raise LineageSelectionError(
            "SELECTION_TIMEZONE_REQUIRED"
        )

    return result.astimezone(timezone.utc)


def select_lineage_baseline(
    *,
    connection,
    process_lock,
    fencing_target_id,
    cluster_uid,
    database_target_id,
    detected_at,
    received_at,
    lock_acquired_at,
    max_baseline_age_seconds=600,
):
    """Select evidence only from a bounded pre-detection window.

    Timestamp inputs require independent validation by
    the future runtime integration boundary.
    """

    if (
        type(max_baseline_age_seconds) is not int
        or not 1 <= max_baseline_age_seconds <= 3600
    ):
        raise LineageSelectionError(
            "INVALID_BASELINE_MAX_AGE"
        )

    target = {
        "fencing_target_id": _text(fencing_target_id),
        "cluster_uid": _text(cluster_uid),
        "database_target_id": _text(database_target_id),
    }

    detected = _aware_timestamp(detected_at)
    received = _aware_timestamp(received_at)
    acquired = _aware_timestamp(lock_acquired_at)

    now = datetime.now(timezone.utc)

    if not (
        detected <= received <= acquired <= now
    ):
        raise LineageSelectionError(
            "INVALID_SELECTION_CHRONOLOGY"
        )

    age = timedelta(
        seconds=max_baseline_age_seconds
    )

    if now - detected > age:
        raise LineageSelectionError(
            "DETECTION_WINDOW_EXPIRED"
        )

    repository = PostgresLineageRepository(
        connection=connection,
        process_lock=process_lock,
    )

    repository._guard()
    repository._assert_schema()

    rows = connection.execute(
        """
        SELECT baseline_id
        FROM main.recovery_postgres_lineage_baselines
        WHERE fencing_target_id = ?
          AND cluster_uid = ?
          AND database_target_id = ?
        """,
        (
            fencing_target_id,
            cluster_uid,
            database_target_id,
        ),
    )

    selected = None
    selected_time = None
    ambiguous = False

    for row in rows:
        baseline = repository.load(
            baseline_id=row[0],
            **target,
        )

        recorded = _aware_timestamp(
            baseline.recorded_at
        )

        oldest_observation = min(
            _aware_timestamp(
                baseline.aws_checked_at
            ),
            _aware_timestamp(
                baseline.onprem_checked_at
            ),
        )

        if recorded >= detected:
            continue

        if acquired - oldest_observation > age:
            continue

        if now - oldest_observation > age:
            continue

        if (
            selected_time is None
            or recorded > selected_time
        ):
            selected = baseline
            selected_time = recorded
            ambiguous = False

        elif recorded == selected_time:
            ambiguous = True

    repository._guard()
    repository._assert_schema()

    if selected is None:
        raise LineageSelectionError(
            "ELIGIBLE_LINEAGE_BASELINE_UNAVAILABLE"
        )

    if ambiguous:
        raise LineageSelectionError(
            "AMBIGUOUS_LINEAGE_BASELINE"
        )

    confirmed = repository.load(
        baseline_id=selected.baseline_id,
        **target,
    )

    if confirmed != selected:
        raise PostgresLineageRepositoryError(
            "LINEAGE_SELECTION_READBACK_MISMATCH"
        )

    if (
        datetime.now(timezone.utc)
        - min(
            _aware_timestamp(
                confirmed.aws_checked_at
            ),
            _aware_timestamp(
                confirmed.onprem_checked_at
            ),
        )
        > age
    ):
        raise LineageSelectionError(
            "SELECTED_BASELINE_EXPIRED"
        )

    process_lock.assert_owned()

    return confirmed
