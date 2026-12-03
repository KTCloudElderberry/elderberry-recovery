from datetime import datetime, timedelta, timezone

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionStatus,
    PostgresWriteExecutionResult,
    PostgresWriteVerificationStatus,
    PostgresWriteVerificationResult,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyConfig,
)
from app.services.postgres_write_verifier import (
    PostgresWriteVerifier,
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
    return PostgresWriteVerificationResult(
        request=write_request,
        status=PostgresWriteVerificationStatus.VERIFIED,
        verifier=VERIFIER_ID,
        checked_at=datetime.now(timezone.utc),
        reason="Synthetic independent readback",
        observed_database_target_id=(
            write_request.database_target_id
        ),
        observed_primary_instance=(
            write_request.primary_instance
        ),
        observed_operation_id=(
            write_request.operation_id
        ),
        observed_probe_token=(
            write_request.probe_token
        ),
        primary_role_confirmed=True,
        independent_connection_confirmed=True,
        persisted_record_confirmed=True,
        evidence_reference="synthetic:independent-readback",
    )


@pytest.fixture
def verifier(config):
    return PostgresWriteVerifier(
        config=config,
        expected_executor=EXECUTOR_ID,
        expected_verifier=VERIFIER_ID,
    )


def verify_result(
    verifier,
    request,
    execution,
    observation,
):
    return verifier.verify(
        request=request,
        execution=execution,
        observation=observation,
    )


def assert_unknown(result):
    assert (
        result.status
        == PostgresWriteVerificationStatus.UNKNOWN
    )
    assert result.persisted_record_confirmed is False
    assert result.reason


def test_valid_independent_readback(
    verifier,
    write_request,
    committed,
    observation,
):
    result = verify_result(
        verifier,
        write_request,
        committed,
        observation,
    )

    assert result == observation
    assert (
        result.status
        == PostgresWriteVerificationStatus.VERIFIED
    )
    assert result.independent_connection_confirmed is True
    assert result.persisted_record_confirmed is True


@pytest.mark.parametrize("value", (
    None,
    {},
    "COMMITTED",
    123,
))
def test_missing_or_invalid_execution(
    verifier,
    write_request,
    observation,
    value,
):
    assert_unknown(
        verify_result(
            verifier,
            write_request,
            value,
            observation,
        )
    )


@pytest.mark.parametrize("status", (
    PostgresWriteExecutionStatus.FAILED,
    PostgresWriteExecutionStatus.UNKNOWN,
))
def test_noncommitted_execution_cannot_verify(
    verifier,
    write_request,
    observation,
    status,
):
    execution = PostgresWriteExecutionResult(
        request=write_request,
        status=status,
        executor=EXECUTOR_ID,
        completed_at=write_request.requested_at,
        reason="Synthetic noncommitted outcome",
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            execution,
            observation,
        )
    )


@pytest.mark.parametrize("value", (
    None,
    {},
    "VERIFIED",
    123,
))
def test_missing_or_invalid_observation(
    verifier,
    write_request,
    committed,
    value,
):
    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            value,
        )
    )


@pytest.mark.parametrize("identity", (
    EXECUTOR_ID,
    "untrusted-verifier",
    "internal:postgres-write-verification",
    "",
    None,
    123,
))
def test_wrong_verifier_identity(
    verifier,
    write_request,
    committed,
    observation,
    identity,
):
    invalid = observation.model_copy(
        update={"verifier": identity}
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


@pytest.mark.parametrize("identity", (
    VERIFIER_ID,
    "untrusted-executor",
    "internal:postgres-write-validation",
))
def test_wrong_executor_identity(
    verifier,
    write_request,
    committed,
    observation,
    identity,
):
    invalid = committed.model_copy(
        update={"executor": identity}
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            invalid,
            observation,
        )
    )


@pytest.mark.parametrize("field,value", (
    ("observed_database_target_id", "other-db"),
    ("observed_primary_instance", "other-primary"),
    ("observed_operation_id", "other-operation"),
    ("observed_probe_token", "b" * 64),
    ("observed_database_target_id", None),
    ("observed_primary_instance", None),
    ("observed_operation_id", None),
    ("observed_probe_token", None),
))
def test_readback_identity_mismatch(
    verifier,
    write_request,
    committed,
    observation,
    field,
    value,
):
    invalid = observation.model_copy(
        update={field: value}
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


@pytest.mark.parametrize("field", (
    "primary_role_confirmed",
    "independent_connection_confirmed",
    "persisted_record_confirmed",
))
@pytest.mark.parametrize("value", (
    False,
    None,
    1,
    "true",
))
def test_invalid_verification_flags(
    verifier,
    write_request,
    committed,
    observation,
    field,
    value,
):
    invalid = observation.model_copy(
        update={field: value}
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


@pytest.mark.parametrize("reference", (
    None,
    "",
    "   ",
    "synthetic:commit",
))
def test_missing_or_reused_evidence_reference(
    verifier,
    write_request,
    committed,
    observation,
    reference,
):
    invalid = observation.model_copy(
        update={"evidence_reference": reference}
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


@pytest.mark.parametrize("seconds", (-60, 60))
def test_stale_or_future_readback(
    verifier,
    write_request,
    committed,
    observation,
    seconds,
):
    invalid = observation.model_copy(
        update={
            "checked_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=seconds)
            )
        }
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


def test_naive_readback_timestamp(
    verifier,
    write_request,
    committed,
    observation,
):
    invalid = observation.model_copy(
        update={
            "checked_at": observation.checked_at.replace(
                tzinfo=None
            )
        }
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


def test_readback_before_commit(
    verifier,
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

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


def test_readback_for_different_request(
    verifier,
    write_request,
    committed,
    observation,
):
    other = write_request.model_copy(
        update={"operation_id": "other-write"}
    )

    invalid = observation.model_copy(
        update={"request": other}
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


def test_corrupted_observation_status(
    verifier,
    write_request,
    committed,
    observation,
):
    invalid = observation.model_copy(
        update={"status": "FORGED_STATUS"}
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


def test_corrupted_execution_status(
    verifier,
    write_request,
    committed,
    observation,
):
    invalid = committed.model_copy(
        update={"status": "FORGED_STATUS"}
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            invalid,
            observation,
        )
    )


def test_not_verified_is_preserved(
    verifier,
    write_request,
    committed,
    observation,
):
    negative = observation.model_copy(
        update={
            "status": (
                PostgresWriteVerificationStatus.NOT_VERIFIED
            ),
            "persisted_record_confirmed": False,
        }
    )

    result = verify_result(
        verifier,
        write_request,
        committed,
        negative,
    )

    assert (
        result.status
        == PostgresWriteVerificationStatus.NOT_VERIFIED
    )
    assert result.persisted_record_confirmed is False


def test_unknown_observation_remains_unknown(
    verifier,
    write_request,
    committed,
    observation,
):
    uncertain = observation.model_copy(
        update={
            "status": (
                PostgresWriteVerificationStatus.UNKNOWN
            ),
            "persisted_record_confirmed": False,
        }
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            uncertain,
        )
    )


@pytest.mark.parametrize("status", (
    PostgresWriteVerificationStatus.NOT_VERIFIED,
    PostgresWriteVerificationStatus.UNKNOWN,
))
def test_nonverified_cannot_claim_success(
    verifier,
    write_request,
    committed,
    observation,
    status,
):
    invalid = observation.model_copy(
        update={"status": status}
    )

    assert_unknown(
        verify_result(
            verifier,
            write_request,
            committed,
            invalid,
        )
    )


@pytest.mark.parametrize("field,value", (
    ("kubernetes_cluster_id", "other-kubernetes"),
    ("namespace", "other-namespace"),
    ("cluster_name", "other-cluster"),
    ("cluster_uid", "other-uid"),
    ("database_target_id", "other-db"),
    ("database_name", "other_database"),
    ("probe_schema", "other_schema"),
    ("probe_table", "other_table"),
))
def test_wrong_configured_target(
    verifier,
    write_request,
    committed,
    observation,
    field,
    value,
):
    changed = write_request.model_copy(
        update={field: value}
    )

    changed_execution = committed.model_copy(
        update={
            "request": changed,
            "observed_database_target_id": (
                changed.database_target_id
            ),
        }
    )

    changed_observation = observation.model_copy(
        update={
            "request": changed,
            "observed_database_target_id": (
                changed.database_target_id
            ),
        }
    )

    assert_unknown(
        verify_result(
            verifier,
            changed,
            changed_execution,
            changed_observation,
        )
    )


def test_expired_write_request(
    verifier,
    write_request,
    committed,
    observation,
):
    stale = write_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=60)
            )
        }
    )

    assert_unknown(
        verify_result(
            verifier,
            stale,
            committed.model_copy(
                update={"request": stale}
            ),
            observation.model_copy(
                update={"request": stale}
            ),
        )
    )


def test_future_write_request(
    verifier,
    write_request,
    committed,
    observation,
):
    future = write_request.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                + timedelta(seconds=60)
            )
        }
    )

    with pytest.raises(ValueError):
        verify_result(
            verifier,
            future,
            committed,
            observation,
        )


@pytest.mark.parametrize("value", (
    None,
    {},
    "invalid",
    123,
))
def test_invalid_request_type(
    verifier,
    committed,
    observation,
    value,
):
    with pytest.raises(ValueError):
        verify_result(
            verifier,
            value,
            committed,
            observation,
        )


@pytest.mark.parametrize("identity", (
    "",
    "   ",
    None,
    123,
    "x" * 129,
    "internal:postgres-write-validation",
    "internal:postgres-write-verification",
))
@pytest.mark.parametrize("field", (
    "expected_executor",
    "expected_verifier",
))
def test_invalid_verifier_configuration(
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
        PostgresWriteVerifier(**arguments)


def test_executor_and_verifier_must_differ(config):
    with pytest.raises(ValueError):
        PostgresWriteVerifier(
            config=config,
            expected_executor=EXECUTOR_ID,
            expected_verifier=EXECUTOR_ID,
        )


def test_executor_cannot_be_observation_provider(config):
    with pytest.raises(ValueError):
        PostgresWriteVerifier(
            config=config,
            expected_executor=config.observation_provider,
            expected_verifier=VERIFIER_ID,
        )


def test_missing_configuration():
    with pytest.raises(ValueError):
        PostgresWriteVerifier(
            config=None,
            expected_executor=EXECUTOR_ID,
            expected_verifier=VERIFIER_ID,
        )
