"""Synthetic external service policy tests.

No real infrastructure, DNS, HTTP, TLS, or database
operations are performed.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.services.external_service_policy import (
    ExternalServiceAction,
    ExternalServicePolicy,
    ExternalServicePolicyDecision,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyStatus,
)

from test_external_service_verification_model import (
    FLAGS,
    service_target,
    service_request,
    make_probe,
)
from test_cloudflare_dns_safety import scenario
from test_cloudflare_dns_executor import updated
from test_cloudflare_dns_verifier import observation
from test_external_service_safety import service_scenario
from test_external_service_verifier import (
    verification_data,
    historical_data,
    timed_probe,
)

import app.services.external_service_policy as policy_module


def make_policy(data):
    return ExternalServicePolicy(
        config=data["config"]
    )


def assert_decision(result, expected):
    assert isinstance(
        result,
        ExternalServicePolicyDecision,
    )

    assert result.action is expected
    assert result.reason

    assert result.submission_allowed is False
    assert result.retry_allowed is False
    assert result.rollback_allowed is False
    assert result.finalization_authorized is False
    assert result.lock_release_allowed is False


def submission(data, history=(), **changes):
    values = {
        "request": data["request"],
        "existing_requests": history,
    }

    values.update(changes)

    return make_policy(data).assess_submission(
        **values
    )


def outcome(data, **changes):
    values = {
        "request": data["request"],
        "safety": data["safety"],
        "probes": data["probes"],
        "evidence_reference": data["evidence_reference"],
    }

    values.update(changes)

    return make_policy(data).assess_outcome(
        **values
    )


def unrelated_history(data, **changes):
    original = data["request"]

    target = original.target.model_copy(
        update={
            "service_id": "historical-service",
            "hostname": "other.example.test",
        }
    )

    values = {
        **original.model_dump(),
        "event_id": "historical-event",
        "incident_id": "historical-incident",
        "operation_id": "historical-service-operation",
        "fencing_operation_id": "historical-fencing",
        "promotion_operation_id": "historical-promotion",
        "write_operation_id": "historical-write",
        "dns_operation_id": "historical-dns",
        "target": target,
        "requested_at": (
            datetime.now(timezone.utc)
            - timedelta(days=1)
        ),
    }

    values.update(changes)

    return type(original).model_validate(values)


def test_new_submission(verification_data):
    result = submission(verification_data)

    assert_decision(
        result,
        ExternalServiceAction.AUTHORIZATION_REQUIRED,
    )

    assert result.operation_id == (
        verification_data["request"].operation_id
    )


def test_exact_duplicate(verification_data):
    assert_decision(
        submission(
            verification_data,
            (verification_data["request"],),
        ),
        ExternalServiceAction.DUPLICATE,
    )


def test_unrelated_history(verification_data):
    assert_decision(
        submission(
            verification_data,
            (unrelated_history(verification_data),),
        ),
        ExternalServiceAction.AUTHORIZATION_REQUIRED,
    )


@pytest.mark.parametrize(
    "history",
    [None, [], {}, True, "invalid", (None,), ({},)],
)
def test_invalid_history(verification_data, history):
    assert_decision(
        submission(verification_data, history),
        ExternalServiceAction.BLOCKED,
    )


@pytest.mark.parametrize(
    "field",
    [
        "event_id",
        "incident_id",
        "operation_id",
        "fencing_operation_id",
        "promotion_operation_id",
        "write_operation_id",
        "dns_operation_id",
    ],
)
def test_conflicting_history(verification_data, field):
    original = verification_data["request"]

    previous = unrelated_history(
        verification_data,
        **{field: getattr(original, field)},
    )

    assert_decision(
        submission(verification_data, (previous,)),
        ExternalServiceAction.BLOCKED,
    )


def test_cross_stage_operation_reuse(verification_data):
    previous = unrelated_history(
        verification_data,
        fencing_operation_id=(
            verification_data["request"].dns_operation_id
        ),
    )

    assert_decision(
        submission(verification_data, (previous,)),
        ExternalServiceAction.BLOCKED,
    )


@pytest.mark.parametrize(
    "field",
    ["service_id", "hostname"],
)
def test_conflicting_service_target(
    verification_data,
    field,
):
    original = verification_data["request"]
    previous = unrelated_history(verification_data)

    target = previous.target.model_copy(
        update={
            field: getattr(original.target, field)
        }
    )

    previous = previous.model_copy(
        update={"target": target}
    )

    assert_decision(
        submission(verification_data, (previous,)),
        ExternalServiceAction.BLOCKED,
    )


@pytest.mark.parametrize("reverse", [False, True])
def test_duplicate_cannot_hide_conflict(
    verification_data,
    reverse,
):
    original = verification_data["request"]

    conflict = unrelated_history(
        verification_data,
        incident_id=original.incident_id,
    )

    history = (original, conflict)

    if reverse:
        history = tuple(reversed(history))

    assert_decision(
        submission(verification_data, history),
        ExternalServiceAction.BLOCKED,
    )


@pytest.mark.parametrize(
    "invalid",
    [None, {}, True, "invalid"],
)
def test_invalid_submission_request(
    verification_data,
    invalid,
):
    assert_decision(
        submission(
            verification_data,
            request=invalid,
        ),
        ExternalServiceAction.BLOCKED,
    )


@pytest.mark.parametrize("age", [31, 65, -10])
def test_invalid_submission_age(
    verification_data,
    age,
):
    data = historical_data(
        verification_data,
        age=age,
    )

    assert_decision(
        submission(data),
        ExternalServiceAction.BLOCKED,
    )


def test_naive_submission_timestamp(verification_data):
    request = verification_data["request"]

    request = request.model_copy(
        update={
            "requested_at": (
                request.requested_at.replace(tzinfo=None)
            )
        }
    )

    assert_decision(
        submission(
            verification_data,
            request=request,
        ),
        ExternalServiceAction.BLOCKED,
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("required_consecutive_successes", 3),
        ("minimum_probe_interval_seconds", 3),
        ("verification_window_seconds", 90),
    ],
)
def test_configuration_mismatch(
    verification_data,
    field,
    value,
):
    request = verification_data["request"].model_copy(
        update={field: value}
    )

    assert_decision(
        submission(
            verification_data,
            request=request,
        ),
        ExternalServiceAction.BLOCKED,
    )

    assert_decision(
        outcome(
            verification_data,
            request=request,
        ),
        ExternalServiceAction.BLOCKED,
    )


def test_finalization_candidate(verification_data):
    result = outcome(verification_data)

    assert_decision(
        result,
        ExternalServiceAction.FINALIZATION_CANDIDATE,
    )

    assert result.operation_id == (
        verification_data["request"].operation_id
    )


@pytest.mark.parametrize(
    "invalid",
    [None, {}, True, "PASSED", 1],
)
def test_missing_or_invalid_safety(
    verification_data,
    invalid,
):
    assert_decision(
        outcome(
            verification_data,
            safety=invalid,
        ),
        ExternalServiceAction.HOLD,
    )


def test_blocked_safety(verification_data):
    safety = replace(
        verification_data["safety"],
        status=ExternalServiceSafetyStatus.BLOCKED,
    )

    assert_decision(
        outcome(
            verification_data,
            safety=safety,
        ),
        ExternalServiceAction.HOLD,
    )


def test_safety_request_mismatch(verification_data):
    request = verification_data["request"].model_copy(
        update={"incident_id": "other-incident"}
    )

    safety = replace(
        verification_data["safety"],
        request=request,
    )

    assert_decision(
        outcome(
            verification_data,
            safety=safety,
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("offset", [-1, 120])
def test_invalid_safety_timestamp(
    verification_data,
    offset,
):
    request = verification_data["request"]

    safety = replace(
        verification_data["safety"],
        checked_at=(
            request.requested_at
            + timedelta(seconds=offset)
        ),
    )

    assert_decision(
        outcome(
            verification_data,
            safety=safety,
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("reason", ["", " ", "x" * 1025])
def test_invalid_safety_reason(
    verification_data,
    reason,
):
    safety = replace(
        verification_data["safety"],
        reason=reason,
    )

    assert_decision(
        outcome(
            verification_data,
            safety=safety,
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "probes",
    [None, [], {}, True, "invalid", ({},)],
)
def test_invalid_probe_history(
    verification_data,
    probes,
):
    assert_decision(
        outcome(
            verification_data,
            probes=probes,
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


def test_probe_history_limit(verification_data):
    probe = verification_data["probes"][0]

    assert_decision(
        outcome(
            verification_data,
            probes=(probe,) * 65,
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("count", [0, 1])
def test_additional_evidence_required(
    verification_data,
    count,
):
    assert_decision(
        outcome(
            verification_data,
            probes=verification_data["probes"][:count],
        ),
        ExternalServiceAction.RECHECK_REQUIRED,
    )


@pytest.mark.parametrize("flag", FLAGS)
def test_failed_probe_requires_recheck(
    verification_data,
    flag,
):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={flag: False}
    )

    assert_decision(
        outcome(
            verification_data,
            probes=(first, second),
        ),
        ExternalServiceAction.RECHECK_REQUIRED,
    )


@pytest.mark.parametrize("flag", FLAGS)
@pytest.mark.parametrize("value", [1, "true", None])
def test_malformed_probe_flag(
    verification_data,
    flag,
    value,
):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={flag: value}
    )

    assert_decision(
        outcome(
            verification_data,
            probes=(first, second),
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("observed_origin_id", "wrong-origin"),
        ("observed_recovery_site_id", "aws-primary"),
    ],
)
def test_wrong_service_identity_holds(
    verification_data,
    field,
    value,
):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={
            field: value,
            "origin_identity_confirmed": False,
        }
    )

    assert_decision(
        outcome(
            verification_data,
            probes=(first, second),
        ),
        ExternalServiceAction.HOLD,
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("observed_origin_id", "wrong-origin"),
        ("observed_recovery_site_id", "aws-primary"),
    ],
)
def test_contradictory_service_identity_requires_reconcile(
    verification_data,
    field,
    value,
):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={field: value}
    )

    assert_decision(
        outcome(
            verification_data,
            probes=(first, second),
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("provider", "unexpected-provider"),
        ("provider", "internal:probe"),
        ("probe_id", ""),
        ("reason", ""),
        ("http_status", "200"),
        ("http_status", True),
        ("evidence_reference", ""),
    ],
)
def test_invalid_probe_metadata(
    verification_data,
    field,
    value,
):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={field: value}
    )

    assert_decision(
        outcome(
            verification_data,
            probes=(first, second),
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "field",
    ["probe_id", "evidence_reference"],
)
def test_duplicate_probe_evidence(
    verification_data,
    field,
):
    first, second = verification_data["probes"]

    second = second.model_copy(
        update={field: getattr(first, field)}
    )

    assert_decision(
        outcome(
            verification_data,
            probes=(first, second),
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


def test_reversed_probe_order(verification_data):
    assert_decision(
        outcome(
            verification_data,
            probes=tuple(
                reversed(verification_data["probes"])
            ),
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


def test_probe_interval_too_short(verification_data):
    first, second = verification_data["probes"]

    started_at = (
        first.checked_at
        + timedelta(seconds=1)
    )

    second = second.model_copy(
        update={
            "started_at": started_at,
            "checked_at": (
                started_at + timedelta(seconds=1)
            ),
        }
    )

    assert_decision(
        outcome(
            verification_data,
            probes=(first, second),
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


def test_probe_predates_safety(verification_data):
    first = verification_data["probes"][0]

    safety = replace(
        verification_data["safety"],
        checked_at=(
            first.started_at
            + timedelta(milliseconds=100)
        ),
    )

    assert_decision(
        outcome(
            verification_data,
            safety=safety,
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "reference",
    [
        None,
        "",
        " ",
        "x" * 513,
        "synthetic:probe-0",
        "synthetic:probe-1",
        123,
    ],
)
def test_invalid_independent_evidence(
    verification_data,
    reference,
):
    assert_decision(
        outcome(
            verification_data,
            evidence_reference=reference,
        ),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


def test_stale_safety_requires_revalidation(
    verification_data,
):
    data = historical_data(
        verification_data,
        age=45,
    )

    request = data["request"]

    probes = (
        timed_probe(request, 0, 35),
        timed_probe(request, 1, 40),
    )

    assert_decision(
        outcome(data, probes=probes),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("successful", [True, False])
def test_expired_window_holds(
    verification_data,
    successful,
):
    data = historical_data(
        verification_data,
        age=65,
    )

    request = data["request"]

    probes = (
        timed_probe(
            request,
            0,
            50,
            application_health_confirmed=successful,
        ),
        timed_probe(request, 1, 55),
    )

    assert_decision(
        outcome(data, probes=probes),
        ExternalServiceAction.HOLD,
    )


def test_failure_resets_success_streak(
    verification_data,
):
    request = verification_data["request"]

    probes = (
        make_probe(request, 0),
        make_probe(
            request,
            1,
            application_health_confirmed=False,
        ),
        make_probe(request, 2),
    )

    assert_decision(
        outcome(
            verification_data,
            probes=probes,
        ),
        ExternalServiceAction.RECHECK_REQUIRED,
    )


def test_trailing_success_streak(
    verification_data,
):
    request = verification_data["request"]

    probes = (
        make_probe(
            request,
            0,
            application_health_confirmed=False,
        ),
        make_probe(request, 1),
        make_probe(request, 2),
    )

    assert_decision(
        outcome(
            verification_data,
            probes=probes,
        ),
        ExternalServiceAction.FINALIZATION_CANDIDATE,
    )


def test_insufficient_remaining_budget(
    verification_data,
    monkeypatch,
):
    request = verification_data["request"]

    deadline = (
        request.requested_at
        + timedelta(
            seconds=request.verification_window_seconds
        )
    )

    current = deadline - timedelta(seconds=1)

    safety = replace(
        verification_data["safety"],
        checked_at=current - timedelta(seconds=1),
    )

    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return current

    monkeypatch.setattr(
        policy_module,
        "datetime",
        FixedClock,
    )

    assert_decision(
        outcome(
            verification_data,
            safety=safety,
            probes=(),
        ),
        ExternalServiceAction.HOLD,
    )


def test_clock_moves_backwards(
    verification_data,
    monkeypatch,
):
    current = datetime.now(timezone.utc)

    readings = iter((
        current,
        current - timedelta(seconds=1),
    ))

    class BackwardClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return next(readings)

    monkeypatch.setattr(
        policy_module,
        "datetime",
        BackwardClock,
    )

    assert_decision(
        outcome(verification_data),
        ExternalServiceAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "config",
    [None, {}, True, "invalid"],
)
def test_invalid_policy_configuration(config):
    with pytest.raises(ValueError):
        ExternalServicePolicy(config=config)


@pytest.mark.parametrize(
    "action",
    list(ExternalServiceAction),
)
def test_all_policy_actions_are_non_authorizing(action):
    result = ExternalServicePolicyDecision(
        action=action,
        operation_id="synthetic-operation",
        reason="Synthetic policy decision",
    )

    assert_decision(result, action)


def test_repeated_outcomes_remain_non_authorizing(
    verification_data,
):
    for _ in range(3):
        assert_decision(
            outcome(verification_data),
            ExternalServiceAction.FINALIZATION_CANDIDATE,
        )
