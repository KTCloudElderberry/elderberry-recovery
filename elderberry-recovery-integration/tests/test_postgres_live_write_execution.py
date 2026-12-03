from datetime import datetime, timezone
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.postgres_primary_identity import (
    CLUSTER_UID,
)

from app.services.postgres_write_transaction import (
    INSERT_SQL,
)

from app.services.postgres_live_write_execution import (
    execute_live_write,
    _execute_writer_transaction,
)


@pytest.fixture
def context():
    request = PostgresWriteRequest(
        event_id=str(uuid4()),
        incident_id=str(uuid4()),
        operation_id=str(uuid4()),
        promotion_operation_id=str(uuid4()),
        fencing_operation_id=str(uuid4()),
        kubernetes_cluster_id="synthetic-onprem",
        namespace="database",
        cluster_name="example-db-onprem",
        cluster_uid=CLUSTER_UID,
        primary_instance="example-db-onprem-1",
        database_target_id="synthetic-postgres",
        database_name="coupon",
        probe_schema="recovery_check",
        probe_table="write_probe",
        probe_token="a" * 64,
        requested_at=datetime.now(timezone.utc),
    )

    primary = {
        "cluster_uid": CLUSTER_UID,
        "primary_instance": request.primary_instance,
        "pod_uid": "synthetic-pod",
        "server_address": "192.0.2.10",
        "server_port": 5432,
        "generation": 5,
        "resource_version": "100",
    }

    connection = MagicMock()

    cursor = (
        connection.cursor.return_value
        .__enter__.return_value
    )

    cursor.fetchone.return_value = (
        "coupon",
        False,
        "off",
        "192.0.2.10",
        5432,
        "writer",
        "123456789",
    )

    cursor.fetchall.return_value = [
        (
            request.operation_id,
            request.probe_token,
        )
    ]

    observe = MagicMock(
        return_value=primary
    )

    interlock = MagicMock()

    return (
        request,
        primary,
        connection,
        cursor,
        observe,
        interlock,
    )


def execute(context):
    return _execute_writer_transaction(
        request=context[0],
        connection=context[2],
        primary=context[1],
        expected_user="writer",
        expected_system_identifier="123456789",
        observe_primary=context[4],
        assert_interlock=context[5],
    )


def test_transaction_success(context):
    result = execute(context)

    assert result["transaction_commit_returned"] is True
    assert result["write_verified"] is False
    assert result["journal_result_persisted"] is False
    assert result["next_stage_authorized"] is False

    assert (
        result["observed_probe_token"]
        == context[0].probe_token
    )

    context[3].execute.assert_any_call(
        INSERT_SQL,
        (
            context[0].operation_id,
            context[0].probe_token,
        ),
    )

    assert context[5].call_count == 3

    context[2].commit.assert_called_once()
    context[2].rollback.assert_not_called()
    context[2].close.assert_called_once()


@pytest.mark.parametrize(
    "boundary",
    [0, 1, 2],
)
def test_interlock_loss_blocks_commit(
    context,
    boundary,
):
    outcomes = [None, None, None]

    outcomes[boundary] = PermissionError(
        "Synthetic fence lost"
    )

    context[5].side_effect = outcomes

    with pytest.raises(PermissionError):
        execute(context)

    context[2].commit.assert_not_called()
    context[2].rollback.assert_called_once()
    context[2].close.assert_called_once()

    if boundary < 2:
        assert not any(
            call.args
            and call.args[0] == INSERT_SQL
            for call in context[3].execute.call_args_list
        )


def test_primary_replacement_blocks_commit(context):
    context[4].return_value = {
        **context[1],
        "pod_uid": "replacement",
    }

    with pytest.raises(PermissionError):
        execute(context)

    context[2].commit.assert_not_called()


def test_wrong_probe_token_blocks_commit(context):
    context[3].fetchall.return_value = [
        (
            context[0].operation_id,
            "b" * 64,
        )
    ]

    with pytest.raises(RuntimeError):
        execute(context)

    context[2].commit.assert_not_called()


def test_commit_error_is_not_success(context):
    context[2].commit.side_effect = RuntimeError(
        "Synthetic commit uncertainty"
    )

    with pytest.raises(RuntimeError):
        execute(context)

    context[2].commit.assert_called_once()
    context[2].rollback.assert_called_once()
    context[2].close.assert_called_once()


def test_live_entry_remains_blocked(context):
    with pytest.raises(
        PermissionError,
        match="POSTGRES_PERSISTENT_FENCING_REQUIRED",
    ):
        execute_live_write(
            request=context[0],
        )
