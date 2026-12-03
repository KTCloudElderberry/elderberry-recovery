"""Fail-closed downstream observation identity checks."""

from datetime import datetime, timezone


def validate_bound_observation(
    *,
    observation,
    expected_identity,
    required_true,
    required_false,
    started_at,
):
    if type(observation) is not dict:
        raise PermissionError("Invalid observation")

    for key, expected in expected_identity.items():
        if key not in observation or observation[key] != expected:
            raise PermissionError(
                "Observation identity mismatch: " + key
            )

    for key in required_true:
        if observation.get(key) is not True:
            raise PermissionError(
                "Required evidence missing: " + key
            )

    for key in required_false:
        if observation.get(key) is not False:
            raise PermissionError(
                "Unexpected evidence authority: " + key
            )

    checked_at = observation.get("checked_at")
    now = datetime.now(timezone.utc)

    for timestamp in (started_at, checked_at):
        if (
            not isinstance(timestamp, datetime)
            or timestamp.utcoffset() is None
        ):
            raise PermissionError("Invalid observation timestamp")

    if not (
        started_at <= checked_at <= now
        and 0 <= (now - started_at).total_seconds() <= 30
    ):
        raise PermissionError("Observation expired")

    return checked_at
