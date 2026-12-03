from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.postgres_write_transaction import (
    INSERT_SQL,
    IsolatedProbeConnection,
    execute_isolated_transaction,
    prepare_insert,
    prepare_readback,
    validate_probe_request,
    validate_probe_rows,
    validate_transaction_identity,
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
        cluster_uid=str(uuid4()),
        primary_instance="example-db-onprem-1",
        database_target_id="synthetic-postgres",
        database_name="coupon",
        probe_schema="recovery_check",
        probe_table="write_probe",
        probe_token="a" * 64,
        requested_at=datetime.now(timezone.utc),
    )


def connection_for(request, **changes):
    arguments = {
        "identity": (
            "coupon",
            False,
            "off",
            "192.0.2.10",
            5432,
        ),
        "rows": [
            (
                request.operation_id,
                request.probe_token,
            )
        ],
    }

    arguments.update(changes)

    return IsolatedProbeConnection(**arguments)


def execute(request, connection):
    return execute_isolated_transaction(
        request=request,
        connection=connection,
        expected_server_address="192.0.2.10",
        expected_server_port=5432,
    )


def test_successful_transaction(request_data):
    connection = connection_for(request_data)

    result = execute(request_data, connection)

    assert result["synthetic_commit_confirmed"] is True
    assert result["live_mutation_authorized"] is False
    assert result["next_stage_authorized"] is False
    assert result["retry_authorized"] is False
    assert result["lock_release_authorized"] is False

    assert connection.calls[-2:] == [
        ("commit",),
        ("close",),
    ]

    inserts = [
        call for call in connection.calls
        if len(call) == 3
        and call[1] == INSERT_SQL
    ]

    assert len(inserts) == 1

    assert inserts[0][2] == (
        request_data.operation_id,
        request_data.probe_token,
    )


@pytest.mark.parametrize(
    "identity",
    [
        ("coupon", True, "off", "192.0.2.10", 5432),
        ("coupon", False, "on", "192.0.2.10", 5432),
        ("other", False, "off", "192.0.2.10", 5432),
        ("coupon", False, "off", "192.0.2.11", 5432),
        ("coupon", False, "off", "192.0.2.10", 5433),
    ],
)
def test_invalid_identity_blocks_insert(
    request_data, identity
):
    connection = connection_for(
        request_data,
        identity=identity,
    )

    with pytest.raises(PermissionError):
        execute(request_data, connection)

    assert not any(
        len(call) == 3 and call[1] == INSERT_SQL
        for call in connection.calls
    )

    assert ("commit",) not in connection.calls
    assert ("rollback",) in connection.calls
    assert connection.calls[-1] == ("close",)


@pytest.mark.parametrize(
    "failure",
    ["insert", "commit"],
)
def test_failure_never_returns_success(
    request_data, failure
):
    connection = connection_for(
        request_data,
        fail_at=failure,
    )

    with pytest.raises(RuntimeError):
        execute(request_data, connection)

    assert ("rollback",) in connection.calls
    assert connection.calls[-1] == ("close",)

    assert connection.calls.count(
        ("commit",)
    ) <= 1


def test_returned_probe_mismatch_blocks_commit(
    request_data,
):
    connection = connection_for(
        request_data,
        rows=[
            (request_data.operation_id, "b" * 64)
        ],
    )

    with pytest.raises(RuntimeError):
        execute(request_data, connection)

    assert ("commit",) not in connection.calls


def test_duplicate_rows_blocked(request_data):
    row = (
        request_data.operation_id,
        request_data.probe_token,
    )

    with pytest.raises(RuntimeError):
        validate_probe_rows(
            request=request_data,
            rows=[row, row],
        )


def test_missing_rows_blocked(request_data):
    with pytest.raises(RuntimeError):
        validate_probe_rows(
            request=request_data,
            rows=[],
        )


def test_foreign_connection_blocked(request_data):
    with pytest.raises(PermissionError):
        execute(request_data, object())


def test_expired_request_blocked(request_data):
    expired = request_data.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=31)
            )
        }
    )

    with pytest.raises(PermissionError):
        validate_probe_request(expired)


@pytest.mark.parametrize(
    "changes",
    [
        {"database_name": "other"},
        {"probe_schema": "public"},
        {"probe_table": "coupons"},
        {"cluster_name": "other-cluster"},
    ],
)
def test_unexpected_target_blocked(
    request_data, changes
):
    request = request_data.model_copy(
        update=changes
    )

    with pytest.raises(PermissionError):
        prepare_insert(request=request)


def test_parameterized_sql(request_data):
    sql, parameters = prepare_insert(
        request=request_data
    )

    assert sql.count("%s") == 2
    assert request_data.probe_token not in sql
    assert request_data.operation_id not in sql
    assert parameters == (
        request_data.operation_id,
        request_data.probe_token,
    )


def test_readback_parameterized(request_data):
    sql, parameters = prepare_readback(
        request=request_data
    )

    assert sql.count("%s") == 1
    assert request_data.operation_id not in sql
    assert parameters == (
        request_data.operation_id,
    )


def test_read_only_primary_observation(request_data):
    assert validate_transaction_identity(
        request=request_data,
        identity=(
            "coupon",
            False,
            "on",
            "192.0.2.10",
            5432,
        ),
        expected_server_address="192.0.2.10",
        expected_server_port=5432,
        read_only=True,
    )
