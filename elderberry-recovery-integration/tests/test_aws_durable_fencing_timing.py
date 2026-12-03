from datetime import datetime, timedelta, timezone

import pytest

from app.services.aws_durable_fencing_timing import (
    validate_durable_fencing_timing,
)


@pytest.fixture
def timing():
    base = datetime.now(timezone.utc)

    offsets = {
        "lock_acquired_at": 0,
        "requested_at": 1,
        "dispatched_at": 2,
        "submission_started_at": 3,
        "execution_completed_at": 4,
        "receipt_recorded_at": 5,
        "receipt_confirmed_at": 6,
        "journal_recorded_at": 7,
        "polling_recorded_at": 180,
        "observation_checked_at": 181,
        "now": 182,
    }

    return {
        key: base + timedelta(seconds=value)
        for key, value in offsets.items()
    }


def test_valid_durable_chronology(timing):
    assert validate_durable_fencing_timing(
        **timing
    ) is True


@pytest.mark.parametrize("elapsed", [60, 120, 180, 280, 300])
def test_async_lifetime_valid(timing, elapsed):
    now = (
        timing["requested_at"]
        + timedelta(seconds=elapsed)
    )

    timing.update(
        now=now,
        polling_recorded_at=now - timedelta(seconds=2),
        observation_checked_at=now - timedelta(seconds=1),
    )

    assert validate_durable_fencing_timing(
        **timing
    ) is True


@pytest.mark.parametrize("elapsed", [301, 600])
def test_async_lifetime_expired(timing, elapsed):
    now = (
        timing["requested_at"]
        + timedelta(seconds=elapsed)
    )

    timing.update(
        now=now,
        polling_recorded_at=now - timedelta(seconds=2),
        observation_checked_at=now - timedelta(seconds=1),
    )

    assert validate_durable_fencing_timing(
        **timing
    ) is False


@pytest.mark.parametrize(
    "earlier,later",
    [
        ("lock_acquired_at", "requested_at"),
        ("requested_at", "dispatched_at"),
        ("dispatched_at", "submission_started_at"),
        ("submission_started_at", "execution_completed_at"),
        ("execution_completed_at", "receipt_recorded_at"),
        ("receipt_recorded_at", "receipt_confirmed_at"),
        ("receipt_confirmed_at", "journal_recorded_at"),
        ("journal_recorded_at", "polling_recorded_at"),
        ("polling_recorded_at", "observation_checked_at"),
        ("observation_checked_at", "now"),
    ],
)
def test_invalid_chronology(timing, earlier, later):
    timing[earlier] = (
        timing[later] + timedelta(microseconds=1)
    )

    assert validate_durable_fencing_timing(
        **timing
    ) is False


def test_submission_started_too_late(timing):
    requested = timing["requested_at"]

    for field, offset in (
        ("submission_started_at", 31),
        ("execution_completed_at", 32),
        ("receipt_recorded_at", 33),
        ("receipt_confirmed_at", 34),
        ("journal_recorded_at", 35),
    ):
        timing[field] = (
            requested + timedelta(seconds=offset)
        )

    assert validate_durable_fencing_timing(
        **timing
    ) is False


def test_observation_expired(timing):
    timing["now"] = (
        timing["observation_checked_at"]
        + timedelta(seconds=31)
    )

    assert validate_durable_fencing_timing(
        **timing
    ) is False


@pytest.mark.parametrize(
    "field",
    [
        "submission_started_at",
        "receipt_recorded_at",
        "receipt_confirmed_at",
        "polling_recorded_at",
    ],
)
@pytest.mark.parametrize("invalid", [None, "", 123])
def test_invalid_timestamp(timing, field, invalid):
    timing[field] = invalid

    assert validate_durable_fencing_timing(
        **timing
    ) is False


def test_naive_timestamp(timing):
    timing["submission_started_at"] = (
        timing["submission_started_at"]
        .replace(tzinfo=None)
    )

    assert validate_durable_fencing_timing(
        **timing
    ) is False
