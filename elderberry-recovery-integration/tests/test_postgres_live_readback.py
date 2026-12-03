from datetime import datetime, timezone
from uuid import uuid4
from unittest.mock import MagicMock

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.postgres_live_readback import (
    SQL_IDENTITY,
    _observe_readback,
    observe_live_write_readback,
)

from app.services.postgres_write_transaction import (
    READBACK_SQL,
)

from app.services.postgres_primary_identity import (
    CLUSTER_UID,
)


@pytest.fixture
def request_data():
    return PostgresWriteRequest(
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


@pytest.fixture
def context(request_data):
    primary = {
        "cluster_uid": CLUSTER_UID,
        "primary_instance": request_data.primary_instance,
        "pod_uid": "synthetic-pod",
        "server_address": "192.0.2.10",
        "server_port": 5432,
        "generation": 5,
        "resource_version": "100",
    }

    identity = (
        "coupon",
        False,
        "on",
        "192.0.2.10",
        5432,
        "monitor",
        "123456789",
    )

    connection = MagicMock()

    cursor = (
        connection.cursor.return_value
        .__enter__.return_value
    )

    cursor.fetchone.return_value = identity

    cursor.fetchall.return_value = [
        (
            request_data.operation_id,
            request_data.probe_token,
        )
    ]

    observe = MagicMock(
        return_value=primary
    )

    connect = MagicMock(
        return_value=connection
    )

    return primary, identity, connection, cursor, observe, connect


def execute(request, context, system_id="123456789"):
    return _observe_readback(
        request=request,
        expected_system_identifier=system_id,
        expected_user="monitor",
        observe_primary=context[4],
        connect_monitor=context[5],
    )


def test_independent_readback(
    request_data,
    context,
):
    result = execute(request_data, context)

    connection = context[2]
    cursor = context[3]

    assert result["probe_record_confirmed"] is True
    assert result["server_identity_confirmed"] is True
    assert result["journal_verified"] is False
    assert result["next_stage_authorized"] is False

    connection.execute.assert_called_once_with(
        "SET TRANSACTION READ ONLY"
    )

    cursor.execute.assert_any_call(
        READBACK_SQL,
        (request_data.operation_id,),
    )

    assert cursor.execute.call_count == 3

    cursor.execute.assert_any_call(SQL_IDENTITY)

    assert context[4].call_count == 2

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_wrong_system_identifier(
    request_data,
    context,
):
    with pytest.raises(PermissionError):
        execute(
            request_data,
            context,
            system_id="987654321",
        )

    context[2].close.assert_called_once()


def test_missing_probe(
    request_data,
    context,
):
    context[3].fetchall.return_value = []

    with pytest.raises(RuntimeError):
        execute(request_data, context)

    context[2].commit.assert_not_called()
    context[2].close.assert_called_once()


def test_wrong_probe_token(
    request_data,
    context,
):
    context[3].fetchall.return_value = [
        (request_data.operation_id, "b" * 64)
    ]

    with pytest.raises(RuntimeError):
        execute(request_data, context)


def test_changed_primary(
    request_data,
    context,
):
    changed = {
        **context[0],
        "pod_uid": "replacement",
    }

    context[4].side_effect = [
        context[0],
        changed,
    ]

    with pytest.raises(PermissionError):
        execute(request_data, context)


def test_changed_sql_identity(
    request_data,
    context,
):
    changed = list(context[1])
    changed[3] = "192.0.2.11"

    context[3].fetchone.side_effect = [
        context[1],
        tuple(changed),
    ]

    with pytest.raises(PermissionError):
        execute(request_data, context)


def test_wrong_primary_request(
    request_data,
    context,
):
    context[0]["primary_instance"] = "other"

    with pytest.raises(PermissionError):
        execute(request_data, context)

    context[5].assert_not_called()


def test_missing_system_identifier(
    request_data,
    context,
):
    with pytest.raises(PermissionError):
        execute(
            request_data,
            context,
            system_id="",
        )

    context[5].assert_not_called()


def test_same_monitor_and_writer_blocked(
    request_data,
    monkeypatch,
):
    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_MONITOR_USER",
        "same-user",
    )

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_WRITER_USER",
        "same-user",
    )

    with pytest.raises(PermissionError):
        observe_live_write_readback(
            request=request_data,
            expected_system_identifier="123456789",
        )


def test_cleanup_on_sql_error(
    request_data,
    context,
):
    context[3].execute.side_effect = RuntimeError(
        "Synthetic SQL error"
    )

    with pytest.raises(RuntimeError):
        execute(request_data, context)

    context[2].rollback.assert_called_once()
    context[2].close.assert_called_once()
    context[2].commit.assert_not_called()
