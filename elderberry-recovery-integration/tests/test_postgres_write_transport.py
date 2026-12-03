from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.postgres_write_transaction import (
    INSERT_SQL,
    READBACK_SQL,
    IsolatedProbeConnection,
)

from app.services.postgres_write_transport import (
    PostgresWriteTransport,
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


def connection_for(
    request,
    *,
    read_only=False,
    rows=None,
    fail_at=None,
):
    return IsolatedProbeConnection(
        identity=(
            "coupon",
            False,
            "on" if read_only else "off",
            "192.0.2.10",
            5432,
        ),
        rows=(
            rows if rows is not None else [
                (
                    request.operation_id,
                    request.probe_token,
                )
            ]
        ),
        fail_at=fail_at,
    )


def execute(
    request,
    connection,
    before_insert=lambda: None,
    before_commit=lambda: None,
):
    return PostgresWriteTransport._execute_transaction(
        request=request,
        connection=connection,
        expected_server_address="192.0.2.10",
        expected_server_port=5432,
        before_insert=before_insert,
        before_commit=before_commit,
    )


def observe(request, connection):
    return PostgresWriteTransport._observe_readback(
        request=request,
        connection=connection,
        expected_server_address="192.0.2.10",
        expected_server_port=5432,
    )


def test_interlock_before_insert_and_commit(
    request_data,
):
    connection = connection_for(request_data)

    def before_insert():
        assert not any(
            len(call) == 3 and call[1] == INSERT_SQL
            for call in connection.calls
        )

        connection.calls.append(("before_insert",))

    def before_commit():
        assert ("commit",) not in connection.calls

        assert any(
            len(call) == 3 and call[1] == INSERT_SQL
            for call in connection.calls
        )

        connection.calls.append(("before_commit",))

    result = execute(
        request_data,
        connection,
        before_insert,
        before_commit,
    )

    assert result["synthetic_commit_confirmed"] is True
    assert result["live_commit_confirmed"] is False
    assert result["next_stage_authorized"] is False

    assert (
        connection.calls.index(("before_insert",))
        < connection.calls.index(("before_commit",))
        < connection.calls.index(("commit",))
    )


@pytest.mark.parametrize(
    "boundary",
    ["insert", "commit"],
)
def test_interlock_failure_blocks_commit(
    request_data,
    boundary,
):
    connection = connection_for(request_data)

    def blocked():
        raise PermissionError("Synthetic fence lost")

    with pytest.raises(PermissionError):
        execute(
            request_data,
            connection,
            before_insert=(
                blocked if boundary == "insert"
                else lambda: None
            ),
            before_commit=(
                blocked if boundary == "commit"
                else lambda: None
            ),
        )

    assert ("commit",) not in connection.calls
    assert ("rollback",) in connection.calls
    assert connection.calls[-1] == ("close",)

    if boundary == "insert":
        assert not any(
            len(call) == 3 and call[1] == INSERT_SQL
            for call in connection.calls
        )


def test_commit_uncertainty_never_returns_success(
    request_data,
):
    connection = connection_for(
        request_data,
        fail_at="commit",
    )

    with pytest.raises(RuntimeError):
        execute(request_data, connection)

    assert connection.calls.count(("commit",)) == 1
    assert ("rollback",) in connection.calls


def test_independent_readback(request_data):
    writer = connection_for(request_data)

    execute(request_data, writer)

    reader = connection_for(
        request_data,
        read_only=True,
    )

    assert writer is not reader

    result = observe(request_data, reader)

    assert result["synthetic_readback_confirmed"] is True
    assert result["live_write_verified"] is False
    assert result["next_stage_authorized"] is False

    assert any(
        len(call) == 3 and call[1] == READBACK_SQL
        for call in reader.calls
    )

    assert not any(
        len(call) == 3 and call[1] == INSERT_SQL
        for call in reader.calls
    )

    assert ("commit",) not in reader.calls

    assert reader.calls[-2:] == [
        ("rollback",),
        ("close",),
    ]


@pytest.mark.parametrize(
    "rows",
    [
        [],
        [("unexpected", "b" * 64)],
    ],
)
def test_missing_or_wrong_readback_blocked(
    request_data,
    rows,
):
    reader = connection_for(
        request_data,
        read_only=True,
        rows=rows,
    )

    with pytest.raises(RuntimeError):
        observe(request_data, reader)

    assert reader.calls[-1] == ("close",)


def test_writable_readback_transaction_blocked(
    request_data,
):
    reader = connection_for(
        request_data,
        read_only=False,
    )

    with pytest.raises(PermissionError):
        observe(request_data, reader)


def test_standby_readback_blocked(request_data):
    reader = connection_for(
        request_data,
        read_only=True,
    )

    reader.identity = (
        "coupon",
        True,
        "on",
        "192.0.2.10",
        5432,
    )

    with pytest.raises(PermissionError):
        observe(request_data, reader)


def test_live_submission_blocked(request_data):
    with pytest.raises(
        PermissionError,
        match="POSTGRES_TRUSTED_LIVE_CONTEXT_REQUIRED",
    ):
        PostgresWriteTransport().submit_live(
            request=request_data,
        )


def test_foreign_connections_blocked(request_data):
    with pytest.raises(PermissionError):
        execute(request_data, object())

    with pytest.raises(PermissionError):
        observe(request_data, object())
