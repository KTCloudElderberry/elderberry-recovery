"""Synthetic DNS execution policy tests."""

from datetime import datetime, timedelta, timezone

import pytest

from app.models.cloudflare_dns import (
    DNSRecordSnapshot,
    CloudflareDNSExecutionStatus,
    CloudflareDNSExecutionResult,
    CloudflareDNSVerificationStatus,
    CloudflareDNSVerificationResult,
)
from app.services.cloudflare_dns_policy import (
    CloudflareDNSAction,
    CloudflareDNSPolicy,
    CloudflareDNSPolicyDecision,
)

from test_cloudflare_dns_safety import scenario
from test_cloudflare_dns_executor import (
    EXECUTOR_ID,
    updated,
)
from test_cloudflare_dns_verifier import (
    VERIFIER_ID,
    observation,
)


def make_policy(scenario, **changes):
    arguments = {
        "config": scenario["config"],
        "expected_executor": EXECUTOR_ID,
        "expected_verifier": VERIFIER_ID,
    }
    arguments.update(changes)
    return CloudflareDNSPolicy(**arguments)


def assert_decision(result, expected):
    assert isinstance(result, CloudflareDNSPolicyDecision)
    assert result.action is expected
    assert result.reason

    assert result.submission_allowed is False
    assert result.retry_allowed is False
    assert result.rollback_allowed is False
    assert result.next_stage_authorized is False
    assert result.lock_release_allowed is False


def submission(scenario, history=(), **changes):
    arguments = {
        "request": scenario["request"],
        "existing_requests": history,
    }
    arguments.update(changes)

    return make_policy(scenario).assess_submission(
        **arguments
    )


def outcome(scenario, execution, evidence=None, **changes):
    arguments = {
        "request": scenario["request"],
        "execution": execution,
        "observation": evidence,
    }
    arguments.update(changes)

    return make_policy(scenario).assess_outcome(
        **arguments
    )


def unrelated_history(scenario, **changes):
    original = scenario["request"]

    record_changes = {
        "zone_id": "e" * 32,
        "record_id": "f" * 32,
        "name": "app.other.test",
    }

    previous = DNSRecordSnapshot(
        **{
            **original.previous_record.model_dump(),
            **record_changes,
        }
    )

    desired = DNSRecordSnapshot(
        **{
            **original.desired_record.model_dump(),
            **record_changes,
        }
    )

    values = {
        "event_id": "historical-event",
        "incident_id": "historical-incident",
        "operation_id": "historical-dns",
        "fencing_operation_id": "historical-fencing",
        "promotion_operation_id": "historical-promotion",
        "write_operation_id": "historical-write",
        "zone_name": "other.test",
        "previous_record": previous,
        "desired_record": desired,
        "requested_at": (
            datetime.now(timezone.utc)
            - timedelta(days=1)
        ),
    }

    values.update(changes)

    return type(original).model_validate(values)


def nonupdated_execution(scenario, status, **changes):
    values = {
        "request": scenario["request"],
        "status": status,
        "executor": EXECUTOR_ID,
        "completed_at": datetime.now(timezone.utc),
        "reason": "Synthetic execution outcome",
    }
    values.update(changes)

    return CloudflareDNSExecutionResult(**values)


def test_new_request_requires_internal_authorization(
    scenario,
):
    assert_decision(
        submission(scenario),
        CloudflareDNSAction.AUTHORIZATION_REQUIRED,
    )


def test_exact_duplicate_is_not_resubmitted(scenario):
    assert_decision(
        submission(
            scenario,
            (scenario["request"],),
        ),
        CloudflareDNSAction.DUPLICATE,
    )


def test_unrelated_old_history_is_allowed(scenario):
    assert_decision(
        submission(
            scenario,
            (unrelated_history(scenario),),
        ),
        CloudflareDNSAction.AUTHORIZATION_REQUIRED,
    )


@pytest.mark.parametrize(
    "history",
    [None, [], {}, "invalid", (None,), ({},)],
)
def test_invalid_history_blocks(scenario, history):
    assert_decision(
        submission(scenario, history),
        CloudflareDNSAction.BLOCKED,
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
    ],
)
def test_conflicting_history_identity_blocks(
    scenario,
    field,
):
    historical = unrelated_history(
        scenario,
        **{
            field: getattr(
                scenario["request"],
                field,
            )
        },
    )

    assert_decision(
        submission(scenario, (historical,)),
        CloudflareDNSAction.BLOCKED,
    )


def test_cross_stage_operation_id_reuse_blocks(scenario):
    historical = unrelated_history(
        scenario,
        operation_id=(
            scenario["request"].promotion_operation_id
        ),
    )

    assert_decision(
        submission(scenario, (historical,)),
        CloudflareDNSAction.BLOCKED,
    )


def test_same_operation_changed_request_blocks(scenario):
    historical = scenario["request"].model_copy(
        update={"event_id": "changed-event"}
    )

    assert_decision(
        submission(scenario, (historical,)),
        CloudflareDNSAction.BLOCKED,
    )


def test_duplicate_cannot_hide_conflict(scenario):
    conflict = unrelated_history(
        scenario,
        incident_id=scenario["request"].incident_id,
    )

    assert_decision(
        submission(
            scenario,
            (scenario["request"], conflict),
        ),
        CloudflareDNSAction.BLOCKED,
    )


def test_conflict_before_duplicate_still_blocks(scenario):
    conflict = unrelated_history(
        scenario,
        event_id=scenario["request"].event_id,
    )

    assert_decision(
        submission(
            scenario,
            (conflict, scenario["request"]),
        ),
        CloudflareDNSAction.BLOCKED,
    )


def test_same_record_target_blocks(scenario):
    original = scenario["request"]

    historical = unrelated_history(
        scenario,
        zone_name=original.zone_name,
        previous_record=original.previous_record,
        desired_record=original.desired_record,
    )

    assert_decision(
        submission(scenario, (historical,)),
        CloudflareDNSAction.BLOCKED,
    )


def test_same_logical_target_changed_record_id_blocks(
    scenario,
):
    original = scenario["request"]

    previous = DNSRecordSnapshot(
        **{
            **original.previous_record.model_dump(),
            "record_id": "f" * 32,
        }
    )

    desired = DNSRecordSnapshot(
        **{
            **original.desired_record.model_dump(),
            "record_id": "f" * 32,
        }
    )

    historical = unrelated_history(
        scenario,
        zone_name=original.zone_name,
        previous_record=previous,
        desired_record=desired,
    )

    assert_decision(
        submission(scenario, (historical,)),
        CloudflareDNSAction.BLOCKED,
    )


def test_future_history_blocks(scenario):
    historical = unrelated_history(
        scenario,
        requested_at=(
            datetime.now(timezone.utc)
            + timedelta(seconds=60)
        ),
    )

    assert_decision(
        submission(scenario, (historical,)),
        CloudflareDNSAction.BLOCKED,
    )


def test_invalid_history_metadata_blocks(scenario):
    historical = unrelated_history(scenario).model_copy(
        update={"operation_id": ""}
    )

    assert_decision(
        submission(scenario, (historical,)),
        CloudflareDNSAction.BLOCKED,
    )


@pytest.mark.parametrize(
    "invalid_request",
    [None, {}, object(), "invalid"],
)
def test_invalid_submission_request_blocks(
    scenario,
    invalid_request,
):
    assert_decision(
        submission(
            scenario,
            request=invalid_request,
        ),
        CloudflareDNSAction.BLOCKED,
    )


@pytest.mark.parametrize("offset", [-60, 60])
def test_invalid_submission_timestamp_blocks(
    scenario,
    offset,
):
    invalid = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=offset)
            )
        }
    )

    assert_decision(
        submission(scenario, request=invalid),
        CloudflareDNSAction.BLOCKED,
    )


def test_naive_submission_timestamp_blocks(scenario):
    invalid = scenario["request"].model_copy(
        update={"requested_at": datetime.now()}
    )

    assert_decision(
        submission(scenario, request=invalid),
        CloudflareDNSAction.BLOCKED,
    )


def test_unconfigured_destination_blocks(scenario):
    original = scenario["request"]

    desired = DNSRecordSnapshot(
        **{
            **original.desired_record.model_dump(),
            "content": "203.0.113.30",
        }
    )

    other = original.model_copy(
        update={"desired_record": desired}
    )

    assert_decision(
        submission(scenario, request=other),
        CloudflareDNSAction.BLOCKED,
    )


def test_forged_proxy_type_blocks(scenario):
    original = scenario["request"]

    forged = original.previous_record.model_copy(
        update={"proxied": 0}
    )

    invalid = original.model_copy(
        update={"previous_record": forged}
    )

    assert_decision(
        submission(scenario, request=invalid),
        CloudflareDNSAction.BLOCKED,
    )


def test_unknown_execution_requires_reconciliation(
    scenario,
):
    execution = nonupdated_execution(
        scenario,
        CloudflareDNSExecutionStatus.UNKNOWN,
    )

    assert_decision(
        outcome(scenario, execution),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


def test_failed_execution_without_evidence_holds(
    scenario,
):
    execution = nonupdated_execution(
        scenario,
        CloudflareDNSExecutionStatus.FAILED,
    )

    assert_decision(
        outcome(scenario, execution),
        CloudflareDNSAction.HOLD,
    )


def test_failed_execution_with_observation_reconciles(
    scenario,
    observation,
):
    execution = nonupdated_execution(
        scenario,
        CloudflareDNSExecutionStatus.FAILED,
    )

    assert_decision(
        outcome(scenario, execution, observation),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


def test_failed_execution_with_api_success_reconciles(
    scenario,
):
    execution = nonupdated_execution(
        scenario,
        CloudflareDNSExecutionStatus.FAILED,
        api_success_confirmed=True,
    )

    assert_decision(
        outcome(scenario, execution),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


def test_failed_execution_with_record_reconciles(
    scenario,
):
    execution = nonupdated_execution(
        scenario,
        CloudflareDNSExecutionStatus.FAILED,
        observed_record=scenario["request"].previous_record,
    )

    assert_decision(
        outcome(scenario, execution),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


def test_updated_execution_requires_verification(
    scenario,
    updated,
):
    assert_decision(
        outcome(scenario, updated),
        CloudflareDNSAction.VERIFY_REQUIRED,
    )


def test_verified_execution_is_next_stage_candidate(
    scenario,
    updated,
    observation,
):
    assert_decision(
        outcome(scenario, updated, observation),
        CloudflareDNSAction.NEXT_STAGE_CANDIDATE,
    )


def test_negative_observation_requires_reconciliation(
    scenario,
    updated,
):
    negative = CloudflareDNSVerificationResult(
        request=scenario["request"],
        status=CloudflareDNSVerificationStatus.NOT_VERIFIED,
        verifier=VERIFIER_ID,
        checked_at=datetime.now(timezone.utc),
        reason="Previous record still observed",
        observed_record=scenario["request"].previous_record,
        independent_query_confirmed=True,
        record_identity_confirmed=True,
        desired_record_confirmed=False,
        evidence_reference="synthetic:negative-readback",
    )

    assert_decision(
        outcome(scenario, updated, negative),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


def test_unknown_observation_requires_reconciliation(
    scenario,
    updated,
):
    evidence = CloudflareDNSVerificationResult(
        request=scenario["request"],
        status=CloudflareDNSVerificationStatus.UNKNOWN,
        verifier=VERIFIER_ID,
        checked_at=datetime.now(timezone.utc),
        reason="Independent observation unavailable",
    )

    assert_decision(
        outcome(scenario, updated, evidence),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "UPDATED"),
        ("executor", "wrong-executor"),
        ("api_success_confirmed", False),
        ("update_confirmed", False),
        ("observed_record", None),
        ("evidence_reference", None),
    ],
)
def test_invalid_execution_requires_reconciliation(
    scenario,
    updated,
    field,
    value,
):
    forged = updated.model_copy(
        update={field: value}
    )

    assert_decision(
        outcome(scenario, forged),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "VERIFIED"),
        ("verifier", EXECUTOR_ID),
        ("verifier", "wrong-verifier"),
        ("independent_query_confirmed", False),
        ("record_identity_confirmed", False),
        ("desired_record_confirmed", False),
        ("observed_record", None),
        ("evidence_reference", None),
    ],
)
def test_invalid_observation_requires_reconciliation(
    scenario,
    updated,
    observation,
    field,
    value,
):
    forged = observation.model_copy(
        update={field: value}
    )

    assert_decision(
        outcome(scenario, updated, forged),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


def test_reused_execution_evidence_reconciles(
    scenario,
    updated,
    observation,
):
    forged = observation.model_copy(
        update={
            "evidence_reference":
                updated.evidence_reference
        }
    )

    assert_decision(
        outcome(scenario, updated, forged),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "execution",
    [None, {}, object(), "UPDATED"],
)
def test_missing_execution_requires_reconciliation(
    scenario,
    execution,
):
    assert_decision(
        outcome(scenario, execution),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize(
    "evidence",
    [{}, object(), "VERIFIED"],
)
def test_invalid_evidence_requires_reconciliation(
    scenario,
    updated,
    evidence,
):
    assert_decision(
        outcome(scenario, updated, evidence),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


def test_future_outcome_request_blocks(
    scenario,
    updated,
    observation,
):
    future = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    assert_decision(
        outcome(
            scenario,
            updated,
            observation,
            request=future,
        ),
        CloudflareDNSAction.BLOCKED,
    )


def test_stale_execution_requires_reconciliation(
    scenario,
    updated,
    observation,
):
    stale = scenario["request"].model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    execution = updated.model_copy(
        update={"request": stale}
    )

    evidence = observation.model_copy(
        update={"request": stale}
    )

    assert_decision(
        outcome(
            scenario,
            execution,
            evidence,
            request=stale,
        ),
        CloudflareDNSAction.RECONCILE_REQUIRED,
    )


def test_same_executor_and_verifier_rejected(scenario):
    with pytest.raises(ValueError):
        make_policy(
            scenario,
            expected_verifier=EXECUTOR_ID,
        )


def test_missing_configuration_rejected(scenario):
    with pytest.raises(ValueError):
        make_policy(scenario, config=None)


@pytest.mark.parametrize(
    "action",
    list(CloudflareDNSAction),
)
def test_all_policy_actions_are_non_authorizing(
    scenario,
    action,
):
    decision = CloudflareDNSPolicyDecision(
        action=action,
        operation_id=scenario["request"].operation_id,
        reason="Synthetic permission check",
    )

    assert_decision(decision, action)


def test_repeated_unknown_outcomes_remain_blocked(
    scenario,
):
    execution = nonupdated_execution(
        scenario,
        CloudflareDNSExecutionStatus.UNKNOWN,
    )

    policy = make_policy(scenario)

    for _ in range(3):
        result = policy.assess_outcome(
            request=scenario["request"],
            execution=execution,
            observation=None,
        )

        assert_decision(
            result,
            CloudflareDNSAction.RECONCILE_REQUIRED,
        )
