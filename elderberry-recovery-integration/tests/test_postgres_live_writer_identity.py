from unittest.mock import call

import pytest

from test_postgres_live_readback import (
    request_data,
    context,
)

from app.services import postgres_live_writer as service
from app.services import postgres_live_identity
from app.services.postgres_live_readback import SQL_IDENTITY


@pytest.fixture
def writer_context(request_data, context, monkeypatch):
    primary, identity, connection, cursor, observe, connect = context

    identity = (
        *identity[:5],
        "writer",
        identity[6],
    )

    cursor.fetchone.return_value = identity

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_WRITER_USER",
        "writer",
    )

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_MONITOR_USER",
        "monitor",
    )

    monkeypatch.setattr(
        service,
        "connect_writer",
        connect,
    )

    monkeypatch.setattr(
        postgres_live_identity,
        "observe_live_primary_identity",
        observe,
    )

    def execute(system_id="123456789", request=None):
        return service.observe_live_writer_identity(
            request=request_data if request is None else request,
            expected_system_identifier=system_id,
        )

    return {
        "request": request_data,
        "primary": primary,
        "identity": identity,
        "connection": connection,
        "cursor": cursor,
        "observe": observe,
        "connect": connect,
        "execute": execute,
    }


def assert_cleanup(c):
    c["connection"].commit.assert_not_called()
    c["connection"].rollback.assert_called_once()
    c["connection"].close.assert_called_once()


def test_valid_writer_identity(writer_context):
    c = writer_context
    result = c["execute"]()

    assert result["operation_id"] == c["request"].operation_id
    assert result["cluster_uid"] == c["request"].cluster_uid
    assert result["system_identifier"] == "123456789"
    assert result["server_address"] == "192.0.2.10"

    for key in (
        "primary_role_confirmed",
        "writer_identity_confirmed",
        "database_identity_confirmed",
        "read_only_transaction_confirmed",
    ):
        assert result[key] is True

    assert result["write_authorized"] is False
    assert result["execution_authorized"] is False

    c["connect"].assert_called_once_with(read_only=True)

    assert c["cursor"].execute.call_args_list == [
        call("SET TRANSACTION READ ONLY"),
        call(SQL_IDENTITY),
        call(SQL_IDENTITY),
    ]

    assert c["observe"].call_count == 2

    assert_cleanup(c)


@pytest.mark.parametrize(
    "index,value",
    [
        (0, "wrong-database"),
        (1, True),
        (2, "off"),
        (3, "192.0.2.99"),
        (4, 5433),
        (5, "monitor"),
        (6, "987654321"),
    ],
)
def test_invalid_sql_identity(writer_context, index, value):
    c = writer_context

    row = list(c["identity"])
    row[index] = value

    c["cursor"].fetchone.return_value = tuple(row)

    with pytest.raises(PermissionError):
        c["execute"]()

    assert_cleanup(c)


def test_primary_replacement(writer_context):
    c = writer_context

    c["observe"].side_effect = [
        c["primary"],
        {
            **c["primary"],
            "pod_uid": "replacement",
        },
    ]

    with pytest.raises(PermissionError):
        c["execute"]()

    assert_cleanup(c)


def test_sql_identity_changed(writer_context):
    c = writer_context

    changed = list(c["identity"])
    changed[3] = "192.0.2.99"

    c["cursor"].fetchone.side_effect = [
        c["identity"],
        tuple(changed),
    ]

    with pytest.raises(PermissionError):
        c["execute"]()

    assert_cleanup(c)


@pytest.mark.parametrize(
    "identity",
    ["", "0", "-1", "invalid", None, 123],
)
def test_invalid_system_identifier(writer_context, identity):
    c = writer_context

    with pytest.raises(PermissionError):
        c["execute"](system_id=identity)

    c["connect"].assert_not_called()
    c["observe"].assert_not_called()


def test_wrong_primary(writer_context):
    c = writer_context

    c["primary"]["primary_instance"] = "wrong-primary"

    with pytest.raises(PermissionError):
        c["execute"]()

    c["connect"].assert_not_called()


def test_wrong_cluster(writer_context):
    c = writer_context

    c["primary"]["cluster_uid"] = "wrong-cluster"

    with pytest.raises(PermissionError):
        c["execute"]()

    c["connect"].assert_not_called()


def test_same_credentials(writer_context, monkeypatch):
    c = writer_context

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_MONITOR_USER",
        "writer",
    )

    with pytest.raises(PermissionError):
        c["execute"]()

    c["connect"].assert_not_called()


def test_missing_writer(writer_context, monkeypatch):
    c = writer_context

    monkeypatch.delenv(
        "ELDERBERRY_POSTGRES_WRITER_USER",
    )

    with pytest.raises(PermissionError):
        c["execute"]()

    c["connect"].assert_not_called()


def test_sql_failure_cleanup(writer_context):
    c = writer_context

    c["cursor"].execute.side_effect = RuntimeError(
        "Synthetic SQL failure"
    )

    with pytest.raises(RuntimeError):
        c["execute"]()

    assert_cleanup(c)


def test_connection_failure(writer_context):
    c = writer_context

    c["connect"].side_effect = RuntimeError(
        "Synthetic connection failure"
    )

    with pytest.raises(RuntimeError):
        c["execute"]()

    c["connection"].commit.assert_not_called()


def test_observation_expired(writer_context, monkeypatch):
    import time

    c = writer_context
    values = iter((100.0, 131.0))

    monkeypatch.setattr(
        time,
        "monotonic",
        lambda: next(values),
    )

    with pytest.raises(TimeoutError):
        c["execute"]()

    assert_cleanup(c)
