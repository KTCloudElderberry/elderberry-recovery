"""Isolated CNPG promotion policy tests.

All requests and observations are synthetic metadata.
No infrastructure backend, database, or network is used.
"""

from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone

import pytest

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
    CNPGPromotionExecutionResult,
    CNPGPromotionExecutionStatus,
    CNPGPromotionVerificationResult,
    CNPGPromotionVerificationStatus,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.cnpg_promotion_policy import (
    CNPGPromotionAction,
    CNPGPromotionPolicy,
    CNPGPromotionPolicyDecision,
)


A = CNPGPromotionAction
E = CNPGPromotionExecutionStatus
V = CNPGPromotionVerificationStatus

EXECUTOR = "test-promotion-executor"
VERIFIER = "test-promotion-verifier"


@pytest.fixture
def config():
    return CNPGPromotionSafetyConfig(
        primary_target_id="test-primary",
        kubernetes_cluster_id="test-k3s",
        namespace="database",
        cluster_name="standby-test",
        cluster_uid="test-cluster-uid",
        fencing_executor="test-fencing-executor",
        fencing_verifier="test-fencing-verifier",
    )


@pytest.fixture
def policy(config):
    return CNPGPromotionPolicy(
        config=config,
        expected_executor=EXECUTOR,
        expected_verifier=VERIFIER,
    )


@pytest.fixture
def promotion_request(config):
    return CNPGPromotionRequest(
        event_id="test-event",
        incident_id="test-incident",
        operation_id="test-promotion-operation",
        fencing_operation_id="test-fencing-operation",
        kubernetes_cluster_id=config.kubernetes_cluster_id,
        namespace=config.namespace,
        cluster_name=config.cluster_name,
        cluster_uid=config.cluster_uid,
        requested_at=(
            datetime.now(timezone.utc)
            - timedelta(seconds=5)
        ),
    )


def changed_request(request, **changes):
    data = request.model_dump()
    data.update(changes)
    return CNPGPromotionRequest.model_validate(data)


def unrelated_request(request, **changes):
    data = request.model_dump()
    data.update(
        event_id="other-event",
        incident_id="other-incident",
        operation_id="other-promotion-operation",
        fencing_operation_id="other-fencing-operation",
        kubernetes_cluster_id="other-k3s",
        namespace="other-database",
        cluster_name="other-standby",
        cluster_uid="other-uid",
    )
    data.update(changes)
    return CNPGPromotionRequest.model_validate(data)


def execution_result(request, status=E.REQUESTED, **changes):
    data = {
        "request": request,
        "status": status,
        "executor": EXECUTOR,
        "completed_at": (
            request.requested_at + timedelta(seconds=1)
        ),
        "reason": "Synthetic submission result",
    }
    data.update(changes)
    return CNPGPromotionExecutionResult.model_validate(data)


def observation_result(request, status=V.VERIFIED, **changes):
    confirmed = status is V.VERIFIED

    data = {
        "request": request,
        "status": status,
        "verifier": VERIFIER,
        "checked_at": (
            request.requested_at + timedelta(seconds=2)
        ),
        "reason": "Synthetic independent observation",
        "observed_cluster_uid": request.cluster_uid,
        "observed_primary_instance": (
            "test-primary-instance" if confirmed else None
        ),
        "primary_role_confirmed": confirmed,
        "operator_state_confirmed": confirmed,
        "evidence_reference": "synthetic-evidence",
    }
    data.update(changes)
    return CNPGPromotionVerificationResult.model_validate(data)


def assert_decision(decision, expected):
    assert isinstance(
        decision,
        CNPGPromotionPolicyDecision,
    )
    assert decision.action is expected
    assert isinstance(decision.reason, str)
    assert decision.reason.strip()

    assert decision.submission_allowed is False
    assert decision.retry_allowed is False
    assert decision.next_stage_authorized is False
    assert decision.lock_release_allowed is False


@pytest.mark.parametrize("action", list(A))
def test_all_actions_deny_mutation_authority(action):
    decision = CNPGPromotionPolicyDecision(
        action=action,
        reason="Synthetic policy decision",
    )
    assert_decision(decision, action)


def test_policy_decision_is_frozen():
    decision = CNPGPromotionPolicyDecision(
        action=A.BLOCKED,
        reason="Synthetic decision",
    )

    with pytest.raises(FrozenInstanceError):
        decision.action = A.NEXT_STAGE_CANDIDATE


@pytest.mark.parametrize(
    "bad_config",
    [None, {}, "invalid", 1],
)
def test_invalid_configuration_rejected(bad_config):
    with pytest.raises(ValueError):
        CNPGPromotionPolicy(
            config=bad_config,
            expected_executor=EXECUTOR,
            expected_verifier=VERIFIER,
        )


@pytest.mark.parametrize(
    "executor,verifier",
    [
        ("", VERIFIER),
        (EXECUTOR, ""),
        (" padded", VERIFIER),
        (EXECUTOR, "padded "),
        (EXECUTOR, EXECUTOR),
        (None, VERIFIER),
        (EXECUTOR, None),
        ("x" * 129, VERIFIER),
        (EXECUTOR, "x" * 129),
    ],
)
def test_invalid_observer_identities(
    config,
    executor,
    verifier,
):
    with pytest.raises(ValueError):
        CNPGPromotionPolicy(
            config=config,
            expected_executor=executor,
            expected_verifier=verifier,
        )


def test_empty_history_requires_authorization(
    policy,
    promotion_request,
):
    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(),
    )

    assert_decision(result, A.AUTHORIZATION_REQUIRED)
    assert "durable reservation" in result.reason


@pytest.mark.parametrize(
    "history",
    [None, [], {}, "", 1],
)
def test_unavailable_or_invalid_history(
    policy,
    promotion_request,
    history,
):
    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=history,
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize(
    "request_value",
    [None, {}, "", 1],
)
def test_invalid_submission_request(
    policy,
    request_value,
):
    result = policy.assess_submission(
        request=request_value,
        existing_requests=(),
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize(
    "field,value",
    [
        ("kubernetes_cluster_id", "wrong-k3s"),
        ("namespace", "wrong-namespace"),
        ("cluster_name", "wrong-cluster"),
        ("cluster_uid", "wrong-uid"),
    ],
)
def test_submission_target_mismatch(
    policy,
    promotion_request,
    field,
    value,
):
    request = changed_request(
        promotion_request,
        **{field: value},
    )
    result = policy.assess_submission(
        request=request,
        existing_requests=(),
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize("offset", [-60, 60])
def test_stale_or_future_submission(
    policy,
    promotion_request,
    offset,
):
    request = changed_request(
        promotion_request,
        requested_at=(
            datetime.now(timezone.utc)
            + timedelta(seconds=offset)
        ),
    )

    result = policy.assess_submission(
        request=request,
        existing_requests=(),
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize("copies", [1, 2, 5])
def test_identical_operation_is_duplicate(
    policy,
    promotion_request,
    copies,
):
    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(promotion_request,) * copies,
    )
    assert_decision(result, A.DUPLICATE)


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "changed-event"),
        ("incident_id", "changed-incident"),
        ("fencing_operation_id", "changed-fencing"),
        ("kubernetes_cluster_id", "changed-k3s"),
        ("namespace", "changed-namespace"),
        ("cluster_name", "changed-cluster"),
        ("cluster_uid", "changed-uid"),
    ],
)
def test_same_operation_id_different_metadata(
    policy,
    promotion_request,
    field,
    value,
):
    existing = changed_request(
        promotion_request,
        **{field: value},
    )

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(existing,),
    )
    assert_decision(result, A.BLOCKED)


def test_same_operation_id_different_timestamp(
    policy,
    promotion_request,
):
    existing = changed_request(
        promotion_request,
        requested_at=(
            promotion_request.requested_at
            - timedelta(seconds=1)
        ),
    )

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(existing,),
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize(
    "shared_field",
    [
        "event_id",
        "incident_id",
        "fencing_operation_id",
    ],
)
def test_different_operation_shared_incident_identity(
    policy,
    promotion_request,
    shared_field,
):
    existing = unrelated_request(
        promotion_request,
        **{
            shared_field:
                getattr(promotion_request, shared_field)
        },
    )

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(existing,),
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize(
    "uid",
    ["test-cluster-uid", "recreated-cluster-uid"],
)
def test_same_logical_target_cannot_be_reused(
    policy,
    promotion_request,
    uid,
):
    existing = unrelated_request(
        promotion_request,
        kubernetes_cluster_id=(
            promotion_request.kubernetes_cluster_id
        ),
        namespace=promotion_request.namespace,
        cluster_name=promotion_request.cluster_name,
        cluster_uid=uid,
    )

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(existing,),
    )
    assert_decision(result, A.BLOCKED)


def test_unrelated_history_requires_authorization(
    policy,
    promotion_request,
):
    existing = unrelated_request(promotion_request)

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(existing,),
    )
    assert_decision(result, A.AUTHORIZATION_REQUIRED)


def test_old_unrelated_history_is_accepted_as_metadata(
    policy,
    promotion_request,
):
    existing = unrelated_request(
        promotion_request,
        requested_at=(
            promotion_request.requested_at
            - timedelta(days=30)
        ),
    )

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(existing,),
    )
    assert_decision(result, A.AUTHORIZATION_REQUIRED)


def test_old_same_target_history_still_blocks(
    policy,
    promotion_request,
):
    existing = changed_request(
        promotion_request,
        operation_id="old-promotion-operation",
        requested_at=(
            promotion_request.requested_at
            - timedelta(days=30)
        ),
    )

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(existing,),
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize(
    "invalid_entry",
    [None, {}, "", 1],
)
def test_invalid_history_entry_blocks(
    policy,
    promotion_request,
    invalid_entry,
):
    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(invalid_entry,),
    )
    assert_decision(result, A.BLOCKED)


def test_future_history_blocks(
    policy,
    promotion_request,
):
    existing = unrelated_request(
        promotion_request,
        requested_at=(
            datetime.now(timezone.utc)
            + timedelta(minutes=1)
        ),
    )

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(existing,),
    )
    assert_decision(result, A.BLOCKED)


def test_conflicting_unrelated_operation_history(
    policy,
    promotion_request,
):
    first = unrelated_request(promotion_request)

    second = changed_request(
        first,
        event_id="conflicting-event",
    )

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(first, second),
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize("reverse", [False, True])
def test_duplicate_does_not_hide_conflicting_history(
    policy,
    promotion_request,
    reverse,
):
    conflicting = changed_request(
        promotion_request,
        operation_id="another-promotion",
    )

    history = (promotion_request, conflicting)

    if reverse:
        history = tuple(reversed(history))

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=history,
    )
    assert_decision(result, A.BLOCKED)


def test_malformed_constructed_history_blocks(
    policy,
    promotion_request,
):
    malformed = promotion_request.model_copy(
        update={"namespace": "INVALID_NAMESPACE"},
    )

    result = policy.assess_submission(
        request=promotion_request,
        existing_requests=(malformed,),
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize(
    "execution_status,expected",
    [
        (E.REQUESTED, A.VERIFY_REQUIRED),
        (E.FAILED, A.HOLD),
        (E.UNKNOWN, A.RECONCILE_REQUIRED),
    ],
)
def test_outcome_without_observation(
    policy,
    promotion_request,
    execution_status,
    expected,
):
    execution = execution_result(
        promotion_request,
        execution_status,
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution,
        observation=None,
    )
    assert_decision(result, expected)


@pytest.mark.parametrize(
    "execution_status,observation_status,expected",
    [
        (E.REQUESTED, V.VERIFIED, A.NEXT_STAGE_CANDIDATE),
        (E.REQUESTED, V.NOT_PROMOTED, A.VERIFY_REQUIRED),
        (E.REQUESTED, V.UNKNOWN, A.RECONCILE_REQUIRED),
        (E.FAILED, V.VERIFIED, A.RECONCILE_REQUIRED),
        (E.FAILED, V.NOT_PROMOTED, A.RECONCILE_REQUIRED),
        (E.FAILED, V.UNKNOWN, A.RECONCILE_REQUIRED),
        (E.UNKNOWN, V.VERIFIED, A.RECONCILE_REQUIRED),
        (E.UNKNOWN, V.NOT_PROMOTED, A.RECONCILE_REQUIRED),
        (E.UNKNOWN, V.UNKNOWN, A.RECONCILE_REQUIRED),
    ],
)
def test_outcome_status_matrix(
    policy,
    promotion_request,
    execution_status,
    observation_status,
    expected,
):
    execution = execution_result(
        promotion_request,
        execution_status,
    )

    observation = observation_result(
        promotion_request,
        observation_status,
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution,
        observation=observation,
    )
    assert_decision(result, expected)


@pytest.mark.parametrize(
    "execution",
    [None, {}, "", 1],
)
def test_missing_or_invalid_execution(
    policy,
    promotion_request,
    execution,
):
    observation = observation_result(promotion_request)

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution,
        observation=observation,
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


@pytest.mark.parametrize(
    "observation",
    [{}, "", 1, False],
)
def test_invalid_observation(
    policy,
    promotion_request,
    observation,
):
    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(promotion_request),
        observation=observation,
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


def test_wrong_execution_identity(
    policy,
    promotion_request,
):
    execution = execution_result(
        promotion_request,
        executor="unexpected-executor",
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution,
        observation=observation_result(promotion_request),
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


def test_execution_request_mismatch(
    policy,
    promotion_request,
):
    other = changed_request(
        promotion_request,
        operation_id="other-operation",
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(other),
        observation=observation_result(promotion_request),
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


@pytest.mark.parametrize(
    "verifier",
    ["wrong-verifier", EXECUTOR],
)
def test_observation_identity_mismatch(
    policy,
    promotion_request,
    verifier,
):
    observation = observation_result(
        promotion_request,
        verifier=verifier,
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(promotion_request),
        observation=observation,
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


def test_observation_request_mismatch(
    policy,
    promotion_request,
):
    other = changed_request(
        promotion_request,
        operation_id="other-operation",
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(promotion_request),
        observation=observation_result(other),
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


def test_future_execution_result(
    policy,
    promotion_request,
):
    execution = execution_result(
        promotion_request,
        completed_at=(
            datetime.now(timezone.utc)
            + timedelta(minutes=1)
        ),
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution,
        observation=None,
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


def test_future_observation(
    policy,
    promotion_request,
):
    observation = observation_result(
        promotion_request,
        checked_at=(
            datetime.now(timezone.utc)
            + timedelta(minutes=1)
        ),
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(promotion_request),
        observation=observation,
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


def test_observation_predates_execution(
    policy,
    promotion_request,
):
    observation = observation_result(
        promotion_request,
        checked_at=promotion_request.requested_at,
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(promotion_request),
        observation=observation,
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


def test_stale_outcome_requires_reconciliation(
    policy,
    promotion_request,
):
    request = changed_request(
        promotion_request,
        requested_at=(
            datetime.now(timezone.utc)
            - timedelta(minutes=1)
        ),
    )

    result = policy.assess_outcome(
        request=request,
        execution=execution_result(request),
        observation=observation_result(request),
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


def test_future_outcome_request_blocks(
    policy,
    promotion_request,
):
    request = changed_request(
        promotion_request,
        requested_at=(
            datetime.now(timezone.utc)
            + timedelta(minutes=1)
        ),
    )

    result = policy.assess_outcome(
        request=request,
        execution=None,
        observation=None,
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize(
    "field,value",
    [
        ("observed_cluster_uid", None),
        ("observed_cluster_uid", "wrong-uid"),
        ("observed_primary_instance", None),
        ("evidence_reference", None),
        ("primary_role_confirmed", False),
        ("operator_state_confirmed", False),
        ("primary_role_confirmed", "true"),
        ("operator_state_confirmed", 1),
    ],
)
def test_malformed_verified_observation(
    policy,
    promotion_request,
    field,
    value,
):
    observation = observation_result(
        promotion_request,
    ).model_copy(
        update={field: value},
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(promotion_request),
        observation=observation,
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


@pytest.mark.parametrize(
    "field",
    ["observed_cluster_uid", "evidence_reference"],
)
def test_negative_observation_requires_evidence(
    policy,
    promotion_request,
    field,
):
    observation = observation_result(
        promotion_request,
        V.NOT_PROMOTED,
        **{field: None},
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(promotion_request),
        observation=observation,
    )
    assert_decision(result, A.RECONCILE_REQUIRED)


@pytest.mark.parametrize(
    "field,value",
    [
        ("kubernetes_cluster_id", "wrong-k3s"),
        ("namespace", "wrong-namespace"),
        ("cluster_name", "wrong-cluster"),
        ("cluster_uid", "wrong-uid"),
    ],
)
def test_outcome_target_mismatch(
    policy,
    promotion_request,
    field,
    value,
):
    request = changed_request(
        promotion_request,
        **{field: value},
    )

    result = policy.assess_outcome(
        request=request,
        execution=execution_result(request),
        observation=observation_result(request),
    )
    assert_decision(result, A.BLOCKED)


@pytest.mark.parametrize(
    "request_value",
    [None, {}, "", 1],
)
def test_invalid_outcome_request(
    policy,
    request_value,
):
    result = policy.assess_outcome(
        request=request_value,
        execution=None,
        observation=None,
    )
    assert_decision(result, A.BLOCKED)


def test_verifier_exception_blocks(
    policy,
    promotion_request,
    monkeypatch,
):
    def fail(**kwargs):
        raise RuntimeError("Synthetic verifier failure")

    monkeypatch.setattr(
        policy._verifier,
        "verify",
        fail,
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(promotion_request),
        observation=observation_result(promotion_request),
    )
    assert_decision(result, A.BLOCKED)


def test_execution_validation_exception_blocks(
    policy,
    promotion_request,
    monkeypatch,
):
    from app.services import cnpg_promotion_policy

    def fail(**kwargs):
        raise RuntimeError("Synthetic validation failure")

    monkeypatch.setattr(
        cnpg_promotion_policy,
        "validate_cnpg_promotion_execution_result",
        fail,
    )

    result = policy.assess_outcome(
        request=promotion_request,
        execution=execution_result(promotion_request),
        observation=None,
    )
    assert_decision(result, A.BLOCKED)


def test_policy_does_not_modify_input_metadata(
    policy,
    promotion_request,
):
    existing = unrelated_request(promotion_request)
    execution = execution_result(promotion_request)
    observation = observation_result(promotion_request)

    before = (
        promotion_request.model_dump(),
        existing.model_dump(),
        execution.model_dump(),
        observation.model_dump(),
    )

    submission = policy.assess_submission(
        request=promotion_request,
        existing_requests=(existing,),
    )

    outcome = policy.assess_outcome(
        request=promotion_request,
        execution=execution,
        observation=observation,
    )

    assert_decision(
        submission,
        A.AUTHORIZATION_REQUIRED,
    )
    assert_decision(
        outcome,
        A.NEXT_STAGE_CANDIDATE,
    )

    after = (
        promotion_request.model_dump(),
        existing.model_dump(),
        execution.model_dump(),
        observation.model_dump(),
    )

    assert before == after


def test_repeated_policy_calls_do_not_grant_authority(
    policy,
    promotion_request,
):
    execution = execution_result(promotion_request)
    observation = observation_result(promotion_request)

    for _ in range(5):
        submission = policy.assess_submission(
            request=promotion_request,
            existing_requests=(),
        )

        outcome = policy.assess_outcome(
            request=promotion_request,
            execution=execution,
            observation=observation,
        )

        assert_decision(
            submission,
            A.AUTHORIZATION_REQUIRED,
        )
        assert_decision(
            outcome,
            A.NEXT_STAGE_CANDIDATE,
        )
