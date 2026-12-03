from datetime import datetime, timedelta, timezone
from dataclasses import FrozenInstanceError

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionResult,
    PostgresWriteExecutionStatus,
    PostgresWriteVerificationResult,
    PostgresWriteVerificationStatus,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyConfig,
)
from app.services.postgres_write_policy import (
    PostgresWriteAction,
    PostgresWritePolicyDecision,
    PostgresWritePolicy,
)


EXECUTOR_ID = "write-executor-test"
VERIFIER_ID = "write-verifier-test"


@pytest.fixture
def config():
    promotion_config = CNPGPromotionSafetyConfig(primary_target_id='aws-primary-test', kubernetes_cluster_id='onprem-test', namespace='database', cluster_name='standby-db', cluster_uid='cluster-uid-001', fencing_executor='fencing-executor-test', fencing_verifier='fencing-verifier-test')
    return PostgresWriteSafetyConfig(promotion_config=promotion_config, promotion_executor='promotion-executor-test', promotion_verifier='promotion-verifier-test', database_target_id='postgres-target-test', database_name='recovery_test', probe_schema='recovery_probe', probe_table='write_checks', observation_provider='post-promotion-provider-test')


@pytest.fixture
def write_request():
    return PostgresWriteRequest(event_id='event-001', incident_id='incident-001', operation_id='write-001', promotion_operation_id='promotion-001', fencing_operation_id='fencing-001', kubernetes_cluster_id='onprem-test', namespace='database', cluster_name='standby-db', cluster_uid='cluster-uid-001', primary_instance='standby-db-1', database_target_id='postgres-target-test', database_name='recovery_test', probe_schema='recovery_probe', probe_table='write_checks', probe_token='a' * 64, requested_at=datetime.now(timezone.utc) - timedelta(seconds=3))


@pytest.fixture
def committed(write_request):
    return PostgresWriteExecutionResult(request=write_request, status=PostgresWriteExecutionStatus.COMMITTED, executor=EXECUTOR_ID, completed_at=datetime.now(timezone.utc), reason='Synthetic commit evidence', observed_database_target_id=write_request.database_target_id, observed_primary_instance=write_request.primary_instance, primary_role_confirmed=True, writable_transaction_confirmed=True, insert_confirmed=True, commit_confirmed=True, evidence_reference='synthetic:commit')


@pytest.fixture
def observation(write_request, committed):
    return PostgresWriteVerificationResult(request=write_request, status=PostgresWriteVerificationStatus.VERIFIED, verifier=VERIFIER_ID, checked_at=datetime.now(timezone.utc), reason='Synthetic independent readback', observed_database_target_id=write_request.database_target_id, observed_primary_instance=write_request.primary_instance, observed_operation_id=write_request.operation_id, observed_probe_token=write_request.probe_token, primary_role_confirmed=True, independent_connection_confirmed=True, persisted_record_confirmed=True, evidence_reference='synthetic:independent-readback')


@pytest.fixture
def policy(config):
    return PostgresWritePolicy(
        config=config,
        expected_executor=EXECUTOR_ID,
        expected_verifier=VERIFIER_ID,
    )


def assert_decision(result, action):
    assert isinstance(
        result,
        PostgresWritePolicyDecision,
    )
    assert result.action is action
    assert isinstance(result.reason, str)
    assert result.reason.strip()

    assert result.submission_allowed is False
    assert result.retry_allowed is False
    assert result.next_stage_authorized is False
    assert result.lock_release_allowed is False


def submit(policy, request, history):
    return policy.assess_submission(
        request=request,
        existing_requests=history,
    )


def outcome(policy, request, execution, observation):
    return policy.assess_outcome(
        request=request,
        execution=execution,
        observation=observation,
    )


def unrelated_request(request):
    return request.model_copy(
        update={
            "event_id": "other-event",
            "incident_id": "other-incident",
            "operation_id": "other-write",
            "promotion_operation_id": "other-promotion",
            "fencing_operation_id": "other-fencing",
            "kubernetes_cluster_id": "other-kubernetes",
            "namespace": "other-namespace",
            "cluster_name": "other-cluster",
            "cluster_uid": "other-uid",
            "primary_instance": "other-primary",
            "database_target_id": "other-db-target",
            "database_name": "other_database",
            "probe_schema": "other_schema",
            "probe_table": "other_table",
            "probe_token": "b" * 64,
        }
    )


@pytest.mark.parametrize("action", tuple(PostgresWriteAction))
def test_all_policy_decisions_deny_permissions(action):
    result = PostgresWritePolicyDecision(
        action=action,
        reason="Synthetic policy decision",
    )

    assert_decision(result, action)


def test_policy_decision_is_immutable():
    result = PostgresWritePolicyDecision(
        action=PostgresWriteAction.BLOCKED,
        reason="Synthetic blocked decision",
    )

    with pytest.raises(FrozenInstanceError):
        result.action = (
            PostgresWriteAction.NEXT_STAGE_CANDIDATE
        )


def test_empty_history_requires_internal_authorization(
    policy,
    write_request,
):
    assert_decision(
        submit(policy, write_request, ()),
        PostgresWriteAction.AUTHORIZATION_REQUIRED,
    )


@pytest.mark.parametrize("history", (
    None,
    [],
    {},
    "",
    123,
    (None,),
    ({},),
    ("invalid",),
))
def test_invalid_or_unavailable_history(
    policy,
    write_request,
    history,
):
    assert_decision(
        submit(policy, write_request, history),
        PostgresWriteAction.BLOCKED,
    )


@pytest.mark.parametrize("count", (1, 2, 3))
def test_exact_duplicate(
    policy,
    write_request,
    count,
):
    assert_decision(
        submit(
            policy,
            write_request,
            (write_request,) * count,
        ),
        PostgresWriteAction.DUPLICATE,
    )


@pytest.mark.parametrize("field,value", (
    ("event_id", "different-event"),
    ("incident_id", "different-incident"),
    ("promotion_operation_id", "different-promotion"),
    ("fencing_operation_id", "different-fencing"),
    ("primary_instance", "different-primary"),
    ("probe_token", "c" * 64),
))
def test_same_operation_id_with_changed_payload(
    policy,
    write_request,
    field,
    value,
):
    existing = write_request.model_copy(
        update={field: value}
    )

    assert_decision(
        submit(policy, write_request, (existing,)),
        PostgresWriteAction.BLOCKED,
    )


@pytest.mark.parametrize("field", (
    "event_id",
    "incident_id",
    "probe_token",
    "database_target_id",
))
def test_related_history_conflicts(
    policy,
    write_request,
    field,
):
    existing = unrelated_request(
        write_request
    ).model_copy(
        update={field: getattr(write_request, field)}
    )

    assert_decision(
        submit(policy, write_request, (existing,)),
        PostgresWriteAction.BLOCKED,
    )


@pytest.mark.parametrize("existing_field", (
    "operation_id",
    "promotion_operation_id",
    "fencing_operation_id",
))
@pytest.mark.parametrize("request_field", (
    "operation_id",
    "promotion_operation_id",
    "fencing_operation_id",
))
def test_cross_stage_operation_identity_conflict(
    policy,
    write_request,
    existing_field,
    request_field,
):
    existing = unrelated_request(
        write_request
    ).model_copy(
        update={
            existing_field: getattr(
                write_request,
                request_field,
            )
        }
    )

    assert_decision(
        submit(policy, write_request, (existing,)),
        PostgresWriteAction.BLOCKED,
    )


def test_logical_target_conflict_despite_changed_uid(
    policy,
    write_request,
):
    fields = (
        "kubernetes_cluster_id",
        "namespace",
        "cluster_name",
        "database_name",
        "probe_schema",
        "probe_table",
    )

    existing = unrelated_request(
        write_request
    ).model_copy(
        update={
            field: getattr(write_request, field)
            for field in fields
        }
    )

    assert existing.cluster_uid != write_request.cluster_uid
    assert (
        existing.database_target_id
        != write_request.database_target_id
    )

    assert_decision(
        submit(policy, write_request, (existing,)),
        PostgresWriteAction.BLOCKED,
    )


def test_unrelated_history_does_not_authorize_submission(
    policy,
    write_request,
):
    existing = unrelated_request(write_request)

    assert_decision(
        submit(policy, write_request, (existing,)),
        PostgresWriteAction.AUTHORIZATION_REQUIRED,
    )


def test_conflicting_history_operation_ids(
    policy,
    write_request,
):
    first = unrelated_request(write_request)

    second = first.model_copy(
        update={
            "event_id": "another-event",
            "probe_token": "c" * 64,
        }
    )

    assert_decision(
        submit(
            policy,
            write_request,
            (first, second),
        ),
        PostgresWriteAction.BLOCKED,
    )


def test_conflicting_history_probe_tokens(
    policy,
    write_request,
):
    first = unrelated_request(write_request)

    second = first.model_copy(
        update={"operation_id": "another-write"}
    )

    assert_decision(
        submit(
            policy,
            write_request,
            (first, second),
        ),
        PostgresWriteAction.BLOCKED,
    )


@pytest.mark.parametrize("reverse", (False, True))
def test_duplicate_does_not_hide_history_conflict(
    policy,
    write_request,
    reverse,
):
    conflict = unrelated_request(
        write_request
    ).model_copy(
        update={"incident_id": write_request.incident_id}
    )

    history = (write_request, conflict)

    if reverse:
        history = history[::-1]

    assert_decision(
        submit(policy, write_request, history),
        PostgresWriteAction.BLOCKED,
    )


def test_old_unresolved_history_remains_blocking(
    policy,
    write_request,
):
    existing = write_request.model_copy(
        update={
            "operation_id": "old-write",
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(days=1)
            ),
        }
    )

    assert_decision(
        submit(policy, write_request, (existing,)),
        PostgresWriteAction.BLOCKED,
    )


def test_old_unrelated_history_is_valid(
    policy,
    write_request,
):
    existing = unrelated_request(
        write_request
    ).model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(days=1)
            )
        }
    )

    assert_decision(
        submit(policy, write_request, (existing,)),
        PostgresWriteAction.AUTHORIZATION_REQUIRED,
    )


def test_future_history_is_blocked(
    policy,
    write_request,
):
    existing = unrelated_request(
        write_request
    ).model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    assert_decision(
        submit(policy, write_request, (existing,)),
        PostgresWriteAction.BLOCKED,
    )


@pytest.mark.parametrize("seconds", (-60, 60))
def test_stale_or_future_submission(
    policy,
    write_request,
    seconds,
):
    invalid = write_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=seconds)
            )
        }
    )

    assert_decision(
        submit(policy, invalid, ()),
        PostgresWriteAction.BLOCKED,
    )


@pytest.mark.parametrize("field,value", (
    ("kubernetes_cluster_id", "other-kubernetes"),
    ("namespace", "other-namespace"),
    ("cluster_name", "other-cluster"),
    ("cluster_uid", "other-uid"),
    ("database_target_id", "other-target"),
    ("database_name", "other_database"),
    ("probe_schema", "other_schema"),
    ("probe_table", "other_table"),
))
def test_wrong_configured_target(
    policy,
    write_request,
    field,
    value,
):
    invalid = write_request.model_copy(
        update={field: value}
    )

    assert_decision(
        submit(policy, invalid, ()),
        PostgresWriteAction.BLOCKED,
    )

    assert_decision(
        outcome(policy, invalid, None, None),
        PostgresWriteAction.BLOCKED,
    )


@pytest.mark.parametrize("value", (
    None,
    {},
    "",
    123,
))
def test_invalid_request_types(policy, value):
    assert_decision(
        submit(policy, value, ()),
        PostgresWriteAction.BLOCKED,
    )

    assert_decision(
        outcome(policy, value, None, None),
        PostgresWriteAction.BLOCKED,
    )


@pytest.mark.parametrize("field,value", (
    ("event_id", ""),
    ("probe_token", "invalid-token"),
    ("operation_id", None),
    ("requested_at", None),
    ("probe_schema", "INVALID SQL"),
))
def test_corrupted_request_fields(
    policy,
    write_request,
    field,
    value,
):
    invalid = write_request.model_copy(
        update={field: value}
    )

    assert_decision(
        submit(policy, invalid, ()),
        PostgresWriteAction.BLOCKED,
    )

    assert_decision(
        outcome(policy, invalid, None, None),
        PostgresWriteAction.BLOCKED,
    )


@pytest.mark.parametrize("value", (
    None,
    {},
    "COMMITTED",
    123,
))
def test_missing_or_invalid_execution(
    policy,
    write_request,
    value,
):
    assert_decision(
        outcome(policy, write_request, value, None),
        PostgresWriteAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("has_observation", (
    False,
    True,
))
@pytest.mark.parametrize("status", (
    PostgresWriteExecutionStatus.UNKNOWN,
    PostgresWriteExecutionStatus.FAILED,
))
def test_noncommitted_outcomes(
    policy,
    write_request,
    observation,
    has_observation,
    status,
):
    execution = PostgresWriteExecutionResult(
        request=write_request,
        status=status,
        executor=EXECUTOR_ID,
        completed_at=datetime.now(timezone.utc),
        reason="Synthetic noncommitted outcome",
    )

    expected = PostgresWriteAction.RECONCILE_REQUIRED

    if (
        status is PostgresWriteExecutionStatus.FAILED
        and not has_observation
    ):
        expected = PostgresWriteAction.HOLD

    assert_decision(
        outcome(
            policy,
            write_request,
            execution,
            observation if has_observation else None,
        ),
        expected,
    )


def test_commit_requires_independent_verification(
    policy,
    write_request,
    committed,
):
    assert_decision(
        outcome(
            policy,
            write_request,
            committed,
            None,
        ),
        PostgresWriteAction.VERIFY_REQUIRED,
    )


def test_verified_write_is_only_next_stage_candidate(
    policy,
    write_request,
    committed,
    observation,
):
    assert_decision(
        outcome(
            policy,
            write_request,
            committed,
            observation,
        ),
        PostgresWriteAction.NEXT_STAGE_CANDIDATE,
    )


@pytest.mark.parametrize("status", (
    PostgresWriteVerificationStatus.NOT_VERIFIED,
    PostgresWriteVerificationStatus.UNKNOWN,
))
def test_unverified_commit_requires_reconciliation(
    policy,
    write_request,
    committed,
    observation,
    status,
):
    negative = observation.model_copy(
        update={
            "status": status,
            "persisted_record_confirmed": False,
        }
    )

    assert_decision(
        outcome(
            policy,
            write_request,
            committed,
            negative,
        ),
        PostgresWriteAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("value", (
    {},
    "VERIFIED",
    123,
))
def test_invalid_observation(
    policy,
    write_request,
    committed,
    value,
):
    assert_decision(
        outcome(
            policy,
            write_request,
            committed,
            value,
        ),
        PostgresWriteAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("field,value", (
    ("executor", "wrong-executor"),
    ("executor", VERIFIER_ID),
    ("commit_confirmed", False),
    ("insert_confirmed", False),
    ("primary_role_confirmed", False),
    ("writable_transaction_confirmed", False),
    ("commit_confirmed", 1),
    ("evidence_reference", None),
    ("observed_database_target_id", "wrong-target"),
    ("observed_primary_instance", "wrong-primary"),
    ("status", "FORGED_STATUS"),
))
def test_corrupted_execution_cannot_advance(
    policy,
    write_request,
    committed,
    observation,
    field,
    value,
):
    invalid = committed.model_copy(
        update={field: value}
    )

    assert_decision(
        outcome(
            policy,
            write_request,
            invalid,
            observation,
        ),
        PostgresWriteAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("field,value", (
    ("verifier", EXECUTOR_ID),
    ("verifier", "wrong-verifier"),
    ("observed_database_target_id", "wrong-target"),
    ("observed_primary_instance", "wrong-primary"),
    ("observed_operation_id", "wrong-operation"),
    ("observed_probe_token", "b" * 64),
    ("primary_role_confirmed", False),
    ("independent_connection_confirmed", False),
    ("persisted_record_confirmed", False),
    ("persisted_record_confirmed", 1),
    ("evidence_reference", None),
    ("evidence_reference", "synthetic:commit"),
    ("status", "FORGED_STATUS"),
))
def test_corrupted_observation_cannot_advance(
    policy,
    write_request,
    committed,
    observation,
    field,
    value,
):
    invalid = observation.model_copy(
        update={field: value}
    )

    assert_decision(
        outcome(
            policy,
            write_request,
            committed,
            invalid,
        ),
        PostgresWriteAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("seconds", (-60, 60))
@pytest.mark.parametrize("stage", (
    "execution",
    "observation",
))
def test_invalid_evidence_time_cannot_advance(
    policy,
    write_request,
    committed,
    observation,
    seconds,
    stage,
):
    invalid_time = (
        datetime.now(timezone.utc)
        + timedelta(seconds=seconds)
    )

    if stage == "execution":
        committed = committed.model_copy(
            update={"completed_at": invalid_time}
        )
    else:
        observation = observation.model_copy(
            update={"checked_at": invalid_time}
        )

    assert_decision(
        outcome(
            policy,
            write_request,
            committed,
            observation,
        ),
        PostgresWriteAction.RECONCILE_REQUIRED,
    )


def test_observation_before_commit(
    policy,
    write_request,
    committed,
    observation,
):
    invalid = observation.model_copy(
        update={
            "checked_at": (
                committed.completed_at
                - timedelta(seconds=1)
            )
        }
    )

    assert_decision(
        outcome(
            policy,
            write_request,
            committed,
            invalid,
        ),
        PostgresWriteAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("stage", (
    "execution",
    "observation",
))
def test_evidence_for_different_operation(
    policy,
    write_request,
    committed,
    observation,
    stage,
):
    other = write_request.model_copy(
        update={"operation_id": "different-write"}
    )

    if stage == "execution":
        committed = committed.model_copy(
            update={"request": other}
        )
    else:
        observation = observation.model_copy(
            update={"request": other}
        )

    assert_decision(
        outcome(
            policy,
            write_request,
            committed,
            observation,
        ),
        PostgresWriteAction.RECONCILE_REQUIRED,
    )


@pytest.mark.parametrize("identity", (
    None,
    "",
    "   ",
    123,
    "x" * 129,
    "internal:postgres-write-validation",
    "internal:postgres-write-verification",
))
@pytest.mark.parametrize("field", (
    "expected_executor",
    "expected_verifier",
))
def test_invalid_policy_identity(
    config,
    identity,
    field,
):
    arguments = {
        "config": config,
        "expected_executor": EXECUTOR_ID,
        "expected_verifier": VERIFIER_ID,
    }

    arguments[field] = identity

    with pytest.raises(ValueError):
        PostgresWritePolicy(**arguments)


def test_policy_requires_independent_verifier(config):
    with pytest.raises(ValueError):
        PostgresWritePolicy(
            config=config,
            expected_executor=EXECUTOR_ID,
            expected_verifier=EXECUTOR_ID,
        )


def test_policy_rejects_missing_configuration():
    with pytest.raises(ValueError):
        PostgresWritePolicy(
            config=None,
            expected_executor=EXECUTOR_ID,
            expected_verifier=VERIFIER_ID,
        )
