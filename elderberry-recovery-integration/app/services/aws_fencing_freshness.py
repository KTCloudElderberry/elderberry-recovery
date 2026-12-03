"""Temporal validation for asynchronous AWS fencing.

This module validates chronology only.

It does not establish evidence authenticity, persistent
fencing, write prevention or recovery execution authority.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


DISPATCH_MAX_AGE = timedelta(seconds=30)
ASYNC_MAX_AGE = timedelta(seconds=300)
OBSERVATION_MAX_AGE = timedelta(seconds=30)


@dataclass(frozen=True)
class AWSFencingFreshnessDecision:
    valid: bool
    reason: str

    @property
    def promotion_authorized(self):
        return False

    @property
    def persistent_fence_confirmed(self):
        return False

    @property
    def write_block_confirmed(self):
        return False

    @property
    def lock_release_authorized(self):
        return False

    @property
    def retry_authorized(self):
        return False


def assess_aws_fencing_freshness(
    *,
    requested_at,
    dispatched_at,
    execution_completed_at,
    observation_checked_at,
    lock_acquired_at,
    current_lock_acquired_at,
    now=None,
):
    """Validate original timestamps without refreshing them."""

    def reject(reason):
        return AWSFencingFreshnessDecision(
            valid=False,
            reason=reason,
        )

    if now is None:
        now = datetime.now(timezone.utc)

    timestamps = (
        requested_at,
        dispatched_at,
        execution_completed_at,
        observation_checked_at,
        lock_acquired_at,
        current_lock_acquired_at,
        now,
    )

    try:
        if not all(
            type(value) is datetime
            and value.utcoffset() is not None
            for value in timestamps
        ):
            return reject("INVALID_TIMESTAMP")

        if lock_acquired_at != current_lock_acquired_at:
            return reject("LOCK_GENERATION_CHANGED")

        if not (
            lock_acquired_at
            <= requested_at
            <= dispatched_at
            <= execution_completed_at
            <= observation_checked_at
            <= now
        ):
            return reject("INVALID_CHRONOLOGY")

        if (
            dispatched_at - requested_at
            > DISPATCH_MAX_AGE
        ):
            return reject("DISPATCH_REQUEST_STALE")

        if (
            now - requested_at
            > ASYNC_MAX_AGE
        ):
            return reject("ASYNC_OPERATION_EXPIRED")

        if (
            now - observation_checked_at
            > OBSERVATION_MAX_AGE
        ):
            return reject("OBSERVATION_STALE")

        return AWSFencingFreshnessDecision(
            valid=True,
            reason="ASYNC_CHRONOLOGY_VALID",
        )

    except Exception:
        return reject("TIMESTAMP_VALIDATION_FAILED")
