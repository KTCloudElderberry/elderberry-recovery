import pytest

from test_postgres_live_readback import (
    request_data,
    context,
)

from app.services import postgres_live_monitor_identity as service


@pytest.fixture
def monitor_context(request_data, context, monkeypatch):
    primary, identity, connection, cursor, observe, connect = context

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_MONITOR_USER",
        "monitor",
    )

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_WRITER_USER",
        "writer",
    )

    monkeypatch.setattr(
        service,
        "connect_live_postgres",
        connect,
    )

    monkeypatch.setattr(
        service,
        "observe_live_primary_identity",
        observe,
    )

    def execute(system_id="123456789", request=None):
        return service.observe_live_monitor_identity(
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


def test_valid_monitor_identity(monitor_context):
    c = monitor_context
    result = c["execute"]()

    assert result["operation_id"] == c["request"].operation_id
    assert result["system_identifier"] == "123456789"
    assert result["primary_identity"] == c["primary"]

    for field in (
        "primary_role_confirmed",
        "monitor_identity_confirmed",
        "database_identity_confirmed",
        "read_only_transaction_confirmed",
    ):
        assert result[field] is True

    assert result["write_authorized"] is False
    assert result["execution_authorized"] is False

    c["connect"].assert_called_once_with(site="onprem")

    c["cursor"].execute.assert_any_call(
        "SET TRANSACTION READ ONLY"
    )

    assert c["cursor"].execute.call_count == 3
    assert c["observe"].call_count == 2

    assert_cleanup(c)


@pytest.mark.parametrize(
    "index,value",
    [
        (0, "other"),
        (1, True),
        (2, "off"),
        (3, "192.0.2.99"),
        (4, 5433),
        (5, "writer"),
        (6, "987654321"),
    ],
)
def test_invalid_sql_identity(
    monitor_context,
    index,
    value,
):
    c = monitor_context

    row = list(c["identity"])
    row[index] = value

    c["cursor"].fetchone.return_value = tuple(row)

    with pytest.raises(PermissionError):
        c["execute"]()

    assert_cleanup(c)


@pytest.mark.parametrize(
    "system_id",
    ["", "0", "-1", None, 123, "invalid"],
)
def test_invalid_system_identifier(
    monitor_context,
    system_id,
):
    c = monitor_context

    with pytest.raises(PermissionError):
        c["execute"](system_id=system_id)

    c["connect"].assert_not_called()


def test_primary_replacement(monitor_context):
    c = monitor_context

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


def test_changed_sql_identity(monitor_context):
    c = monitor_context

    changed = list(c["identity"])
    changed[3] = "192.0.2.99"

    c["cursor"].fetchone.side_effect = [
        c["identity"],
        tuple(changed),
    ]

    with pytest.raises(PermissionError):
        c["execute"]()

    assert_cleanup(c)


def test_same_credentials(monitor_context, monkeypatch):
    c = monitor_context

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_MONITOR_USER",
        "writer",
    )

    with pytest.raises(PermissionError):
        c["execute"]()

    c["connect"].assert_not_called()


def test_wrong_primary(monitor_context):
    c = monitor_context

    c["primary"]["primary_instance"] = "other"

    with pytest.raises(PermissionError):
        c["execute"]()

    c["connect"].assert_not_called()


def test_sql_failure_cleanup(monitor_context):
    c = monitor_context

    c["cursor"].execute.side_effect = RuntimeError(
        "Synthetic SQL failure"
    )

    with pytest.raises(RuntimeError):
        c["execute"]()

    assert_cleanup(c)


def test_expired_observation(monitor_context, monkeypatch):
    c = monitor_context

    values = iter((100.0, 131.0))

    monkeypatch.setattr(
        service,
        "monotonic",
        lambda: next(values),
    )

    with pytest.raises(TimeoutError):
        c["execute"]()

    assert_cleanup(c)
