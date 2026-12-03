"""Fail-closed lifecycle decisions for an approved retry."""

from dataclasses import dataclass
from math import isfinite


@dataclass(frozen=True)
class RetryLifecycleDecision:
    continue_running: bool
    reason: str
    dispatch_authorized: bool = False
    promotion_authorized: bool = False
    lock_release_authorized: bool = False


def assess_retry_lifecycle(
    *,
    expected_event_id,
    expected_incident_id,
    event_id,
    incident_id,
    status,
    incident_status,
    elapsed_seconds,
    max_seconds=300,
):
    def stop(reason):
        return RetryLifecycleDecision(False, reason)

    if (
        not expected_event_id
        or not expected_incident_id
        or event_id != expected_event_id
        or incident_id != expected_incident_id
    ):
        return stop("RETRY_CONTEXT_MISMATCH")

    if (
        type(elapsed_seconds) not in (int, float)
        or type(max_seconds) not in (int, float)
        or not isfinite(elapsed_seconds)
        or not isfinite(max_seconds)
        or elapsed_seconds < 0
        or max_seconds <= 0
    ):
        return stop("RETRY_INVALID_TIME_BOUNDARY")

    if status == "HOLD":
        return stop("RETRY_HELD")

    if status == "FAILED":
        return stop("RETRY_FAILED")

    if status == "COMPLETED":
        return stop("RETRY_COMPLETION_REVIEW")

    if incident_status == "CLOSED":
        return stop("RETRY_INCIDENT_CLOSED")

    if incident_status != "OPEN":
        return stop("RETRY_INCIDENT_STATE_UNKNOWN")

    if elapsed_seconds >= max_seconds:
        return stop("RETRY_RUNTIME_LIMIT_REACHED")

    if status not in ("RECOVERING", "VERIFYING"):
        return stop("RETRY_STATE_REVIEW_REQUIRED")

    return RetryLifecycleDecision(
        True,
        "RETRY_CONTINUATION_CANDIDATE",
    )
