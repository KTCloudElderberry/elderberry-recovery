"""Validate persisted AWS submission chronology.

A submission guard timestamp is a durable pre-submission
boundary, not proof of the actual AWS API transmission time.
"""

from datetime import datetime, timedelta, timezone


def validate_durable_fencing_timing(
    *,
    lock_acquired_at,
    requested_at,
    dispatched_at,
    submission_started_at,
    execution_completed_at,
    receipt_recorded_at,
    receipt_confirmed_at,
    journal_recorded_at,
    polling_recorded_at,
    observation_checked_at,
    now=None,
):
    if now is None:
        now = datetime.now(timezone.utc)

    values = (
        lock_acquired_at,
        requested_at,
        dispatched_at,
        submission_started_at,
        execution_completed_at,
        receipt_recorded_at,
        receipt_confirmed_at,
        journal_recorded_at,
        polling_recorded_at,
        observation_checked_at,
        now,
    )

    try:
        if any(
            type(value) is not datetime
            or value.tzinfo is None
            or value.utcoffset() is None
            for value in values
        ):
            return False

        if any(
            earlier > later
            for earlier, later in zip(
                values, values[1:]
            )
        ):
            return False

        if (
            submission_started_at - requested_at
            > timedelta(seconds=30)
        ):
            return False

        if (
            now - requested_at
            > timedelta(seconds=300)
        ):
            return False

        if (
            now - observation_checked_at
            > timedelta(seconds=30)
        ):
            return False

        return True

    except Exception:
        return False
