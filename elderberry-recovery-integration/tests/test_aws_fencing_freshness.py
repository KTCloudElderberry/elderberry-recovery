from datetime import datetime, timedelta, timezone

import pytest

from app.services.aws_fencing_freshness import (
    assess_aws_fencing_freshness,
)


@pytest.fixture
def timestamps():

    now = datetime.now(timezone.utc)

    lock = now - timedelta(seconds=200)

    return {
        "now": now,
        "lock_acquired_at": lock,
        "current_lock_acquired_at": lock,
        "requested_at": now-timedelta(seconds=180),
        "dispatched_at": now-timedelta(seconds=175),
        "execution_completed_at": (
            now-timedelta(seconds=170)
        ),
        "observation_checked_at": (
            now-timedelta(seconds=2)
        ),
    }


def assert_no_authority(result):

    assert result.promotion_authorized is False
    assert result.persistent_fence_confirmed is False
    assert result.write_block_confirmed is False
    assert result.lock_release_authorized is False
    assert result.retry_authorized is False


def test_valid_async_operation(timestamps):

    result = assess_aws_fencing_freshness(
        **timestamps
    )

    assert result.valid is True
    assert result.reason == "ASYNC_CHRONOLOGY_VALID"

    assert_no_authority(result)


@pytest.mark.parametrize(
    "case,reason",
    [
        ("stale_dispatch", "DISPATCH_REQUEST_STALE"),
        ("expired", "ASYNC_OPERATION_EXPIRED"),
        ("stale_observation", "OBSERVATION_STALE"),
        ("future_observation", "INVALID_CHRONOLOGY"),
        ("early_observation", "INVALID_CHRONOLOGY"),
        ("early_execution", "INVALID_CHRONOLOGY"),
        ("early_dispatch", "INVALID_CHRONOLOGY"),
        ("early_request", "INVALID_CHRONOLOGY"),
        ("lock_changed", "LOCK_GENERATION_CHANGED"),
        ("naive_timestamp", "INVALID_TIMESTAMP"),
        ("missing_timestamp", "INVALID_TIMESTAMP"),
        ("invalid_type", "INVALID_TIMESTAMP"),
    ],
)
def test_rejected_chronology(
    timestamps, case, reason
):

    t = timestamps
    now = t["now"]

    if case == "stale_dispatch":
        t["dispatched_at"] = (
            t["requested_at"]+timedelta(seconds=31)
        )
        t["execution_completed_at"] = (
            t["dispatched_at"]+timedelta(seconds=1)
        )

    elif case == "expired":
        t["requested_at"] = now-timedelta(seconds=301)
        t["dispatched_at"] = now-timedelta(seconds=300)
        t["execution_completed_at"] = (
            now-timedelta(seconds=299)
        )
        t["lock_acquired_at"] = (
            now-timedelta(seconds=310)
        )
        t["current_lock_acquired_at"] = (
            t["lock_acquired_at"]
        )

    elif case == "stale_observation":
        t["observation_checked_at"] = (
            now-timedelta(seconds=31)
        )

    elif case == "future_observation":
        t["observation_checked_at"] = (
            now+timedelta(seconds=1)
        )

    elif case == "early_observation":
        t["observation_checked_at"] = (
            t["execution_completed_at"]
            -timedelta(seconds=1)
        )

    elif case == "early_execution":
        t["execution_completed_at"] = (
            t["dispatched_at"]-timedelta(seconds=1)
        )

    elif case == "early_dispatch":
        t["dispatched_at"] = (
            t["requested_at"]-timedelta(seconds=1)
        )

    elif case == "early_request":
        t["requested_at"] = (
            t["lock_acquired_at"]-timedelta(seconds=1)
        )

    elif case == "lock_changed":
        t["current_lock_acquired_at"] += (
            timedelta(seconds=1)
        )

    elif case == "naive_timestamp":
        t["requested_at"] = (
            t["requested_at"].replace(tzinfo=None)
        )

    elif case == "missing_timestamp":
        t["observation_checked_at"] = None

    elif case == "invalid_type":
        t["dispatched_at"] = "invalid"

    result = assess_aws_fencing_freshness(**t)

    assert result.valid is False
    assert result.reason == reason

    assert_no_authority(result)


@pytest.mark.parametrize(
    "seconds,expected",
    [
        (299, True),
        (300, True),
        (301, False),
    ],
)
def test_async_boundary(
    timestamps, seconds, expected
):

    t = timestamps
    now = t["now"]

    t["requested_at"] = (
        now-timedelta(seconds=seconds)
    )

    t["dispatched_at"] = (
        t["requested_at"]+timedelta(seconds=1)
    )

    t["execution_completed_at"] = (
        t["dispatched_at"]+timedelta(seconds=1)
    )

    t["lock_acquired_at"] = (
        t["requested_at"]-timedelta(seconds=1)
    )

    t["current_lock_acquired_at"] = (
        t["lock_acquired_at"]
    )

    result = assess_aws_fencing_freshness(**t)

    assert result.valid is expected
    assert_no_authority(result)


@pytest.mark.parametrize(
    "seconds,expected",
    [
        (29, True),
        (30, True),
        (31, False),
    ],
)
def test_observation_boundary(
    timestamps, seconds, expected
):

    timestamps["observation_checked_at"] = (
        timestamps["now"]-timedelta(seconds=seconds)
    )

    result = assess_aws_fencing_freshness(
        **timestamps
    )

    assert result.valid is expected
    assert_no_authority(result)


@pytest.mark.parametrize(
    "seconds,expected",
    [
        (29, True),
        (30, True),
        (31, False),
    ],
)
def test_dispatch_boundary(
    timestamps, seconds, expected
):

    t = timestamps

    t["dispatched_at"] = (
        t["requested_at"]+timedelta(seconds=seconds)
    )

    t["execution_completed_at"] = (
        t["dispatched_at"]+timedelta(seconds=1)
    )

    result = assess_aws_fencing_freshness(**t)

    assert result.valid is expected
    assert_no_authority(result)
