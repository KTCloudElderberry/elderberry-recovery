from datetime import timedelta
from pathlib import Path
import socket

import boto3
import pytest

from botocore.stub import Stubber

from app.db.aws_submission_guard import (
    AWSSubmissionGuard,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.models.postgres_trust_evidence import (
    PostgresTrustEvidence,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.aws_fencing_execution import (
    record_sdk_submission,
)

from app.services.aws_fencing_mutation_client import (
    AWSFencingMutationClient,
)

from app.services.postgres_fencing_dispatch_trust import (
    FencingDispatchTrustValidator,
)

from test_aws_submission_path_integration import (
    submission_context,
)


@pytest.fixture
def sdk_context(submission_context, monkeypatch):
    data = submission_context

    connection = data["connection"]
    lock = data["lock"]
    request = data["request"]
    operation = data["dispatch"].operation

    paths = connection.execute(
        "PRAGMA database_list"
    ).fetchall()

    path = Path(
        next(
            row[2] for row in paths
            if row[1] == "main"
        )
    ).resolve()

    assert path.is_relative_to(Path("/tmp"))

    assert any(
        part.startswith("pytest-")
        for part in path.parts
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_MUTATIONS_ENABLED",
        "false",
    )

    monkeypatch.setenv(
        "AWS_EC2_METADATA_DISABLED",
        "true",
    )

    def deny_network(*args, **kwargs):
        raise AssertionError(
            "Actual network access prohibited"
        )

    monkeypatch.setattr(
        socket.socket,
        "connect",
        deny_network,
    )

    monkeypatch.setattr(
        socket.socket,
        "connect_ex",
        deny_network,
    )

    monkeypatch.setattr(
        socket,
        "create_connection",
        deny_network,
    )

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        deny_network,
    )

    trust = PostgresTrustRepository(
        connection=connection,
        process_lock=lock,
    )

    trust.install_schema()

    evidence = PostgresTrustEvidence(
        event_id=request.event_id,
        incident_id=request.incident_id,
        attempt_id=operation.attempt_id,
        fencing_operation_id=request.operation_id,
        lock_acquired_at=operation.lock_acquired_at,
        cluster_uid="isolated-cnpg-cluster",
        database_target_id="isolated-postgres",
        system_identifier="7581234567890123456",
        observed_at=(
            request.requested_at
            - timedelta(seconds=2)
        ),
        recorded_at=(
            request.requested_at
            - timedelta(seconds=1)
        ),
        evidence_reference=(
            "isolated:postgres-lineage:sdk-test"
        ),
    )

    guard = AWSSubmissionGuard(
        connection=connection,
        process_lock=lock,
    )

    guard.install_schema()

    session = boto3.session.Session(
        aws_access_key_id="example-test-credential-not-for-production",
        aws_secret_access_key="example-test-credential-not-for-production",
        aws_session_token="example-test-credential-not-for-production",
        region_name="ap-northeast-2",
    )

    transport = AWSFencingMutationClient(
        session=session,
        nodegroup_name=data["plan"].nodegroup_name,
    )

    data.update(
        trust=trust,
        evidence=evidence,
        guard=guard,
        transport=transport,
        monkeypatch=monkeypatch,
    )

    try:
        yield data
    finally:
        transport.close()


def save_trust(data):
    data["trust"].record(
        evidence=data["evidence"],
    )

    assert data["trust"].load(
        fencing_operation_id=data["operation_id"],
    ) == data["evidence"]


def submit(data):
    return record_sdk_submission(
        connection=data["connection"],
        process_lock=data["lock"],
        stage_service=data["stage"],
        request=data["request"],
        plan=data["plan"],
        dispatch=data["dispatch"],
        mutation_client=data["transport"],
    )


def latest(data):
    return data["repository"].get_latest(
        data["operation_id"]
    )


def aws_record(data):
    return data["aws"].load(
        operation_id=data["operation_id"],
    )


def guard_record(data):
    return data["guard"].load(
        operation_id=data["operation_id"],
    )


def assert_lock(data):
    connection = data["connection"]

    row = connection.execute("""
        SELECT event_id, acquired_at
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
    """).fetchone()

    assert row is not None

    assert row[0] == data["request"].event_id

    from datetime import datetime

    assert datetime.fromisoformat(row[1]) == (
        data["dispatch"].operation.lock_acquired_at
    )

    data["lock"].assert_owned()

    assert not connection.in_transaction


def assert_no_authority(data):
    record = aws_record(data)

    for key in (
        "dispatch_authorized",
        "retry_authorized",
        "promotion_authorized",
        "lock_release_authorized",
    ):
        assert record[key] is False

    guard = guard_record(data)

    if guard is not None:
        assert guard["retry_authorized"] is False
        assert guard["live_mutation_authorized"] is False

    assert_lock(data)


def assert_pre_submission_block(data):
    assert guard_record(data) is None
    assert aws_record(data)["state"] == "PREPARED"
    assert latest(data) == data["dispatch"]

    assert_no_authority(data)


def deny_transport(data):
    calls = []

    def forbidden(*args, **kwargs):
        calls.append(True)

        raise AssertionError(
            "Unexpected SDK submission"
        )

    data["monkeypatch"].setattr(
        AWSFencingMutationClient,
        "submit",
        forbidden,
    )

    return calls


def test_sdk_durable_success(sdk_context):
    data = sdk_context

    save_trust(data)

    with Stubber(data["transport"]._eks) as stub:
        stub.add_response(
            "update_nodegroup_config",
            data["response"],
            data["plan"].parameters,
        )

        submit(data)

        stub.assert_no_pending_responses()

    record = aws_record(data)
    guard = guard_record(data)
    entry = latest(data)

    assert record["state"] == "RECEIPT_RECORDED"
    assert record["update_id"] == data["update_id"]

    assert record["receipt"]["update_id"] == (
        data["update_id"]
    )

    assert guard["state"] == "RECEIPT_CONFIRMED"
    assert guard["update_id"] == data["update_id"]

    assert entry.status is JournalStatus.RESULT_RECORDED
    assert entry.revision == 2

    assert data["trust"].load(
        fencing_operation_id=data["operation_id"],
    ) == data["evidence"]

    history = data["repository"].get_history(
        data["operation_id"]
    )

    assert len(history) == 3

    assert tuple(item.status for item in history) == (
        JournalStatus.INTENT_RECORDED,
        JournalStatus.DISPATCHING,
        JournalStatus.RESULT_RECORDED,
    )

    assert_no_authority(data)


def test_missing_trust_blocks_submission(sdk_context):
    data = sdk_context

    calls = deny_transport(data)

    with pytest.raises(
        (PermissionError, RuntimeError, ValueError)
    ):
        submit(data)

    assert calls == []

    assert_pre_submission_block(data)


@pytest.mark.parametrize(
    "flag",
    [
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
    ],
)
def test_disabled_policy_blocks_submission(
    sdk_context,
    flag,
):
    data = sdk_context

    save_trust(data)

    data["monkeypatch"].setenv(flag, "false")

    calls = deny_transport(data)

    with pytest.raises(
        (PermissionError, RuntimeError, ValueError)
    ):
        submit(data)

    assert calls == []

    assert_pre_submission_block(data)


def test_duplicate_sdk_submission_blocked(
    sdk_context,
):
    data = sdk_context

    save_trust(data)

    with Stubber(data["transport"]._eks) as stub:
        stub.add_response(
            "update_nodegroup_config",
            data["response"],
            data["plan"].parameters,
        )

        submit(data)

        stub.assert_no_pending_responses()

    before_record = aws_record(data)
    before_guard = guard_record(data)
    before_history = data["repository"].get_history(
        data["operation_id"]
    )

    calls = deny_transport(data)

    with pytest.raises(
        (PermissionError, RuntimeError, ValueError)
    ):
        submit(data)

    assert calls == []

    assert aws_record(data) == before_record
    assert guard_record(data) == before_guard

    assert data["repository"].get_history(
        data["operation_id"]
    ) == before_history

    assert_no_authority(data)


def test_sdk_checks_trust_twice(sdk_context):
    data = sdk_context

    save_trust(data)

    original = FencingDispatchTrustValidator.validate

    observed_states = []

    def observe_validation(self, **kwargs):
        guard = guard_record(data)

        observed_states.append(
            None if guard is None else guard["state"]
        )

        return original(self, **kwargs)

    data["monkeypatch"].setattr(
        FencingDispatchTrustValidator,
        "validate",
        observe_validation,
    )

    with Stubber(data["transport"]._eks) as stub:
        stub.add_response(
            "update_nodegroup_config",
            data["response"],
            data["plan"].parameters,
        )

        submit(data)

        stub.assert_no_pending_responses()

    assert observed_states == [
        None,
        "SUBMISSION_STARTED",
    ]

    assert latest(data).status is (
        JournalStatus.RESULT_RECORDED
    )

    assert_no_authority(data)
