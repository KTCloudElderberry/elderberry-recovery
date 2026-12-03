import pytest

from test_postgres_live_readback import (
    request_data,
    context,
)

from app.services import postgres_live_probe_target as service


@pytest.fixture
def probe_context(request_data, context, monkeypatch):
    primary, identity, connection, cursor, observe, connect = context

    identity = (*identity[:5], "writer", identity[6])

    cursor.fetchone.return_value = identity

    cursor.fetchall.return_value = [
        ("r", True, True, True, False, False)
    ]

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
        service,
        "observe_live_primary_identity",
        observe,
    )

    def execute(system_id="123456789", request=None):
        return service.observe_live_probe_target(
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


def test_valid_probe_target(probe_context):
    c = probe_context
    result = c["execute"]()

    assert result["operation_id"] == c["request"].operation_id
    assert result["system_identifier"] == "123456789"

    for field in (
        "probe_table_exists",
        "schema_usage_confirmed",
        "select_privilege_confirmed",
        "insert_privilege_confirmed",
        "read_only_transaction_confirmed",
    ):
        assert result[field] is True

    for field in (
        "actual_write_verified",
        "write_authorized",
        "execution_authorized",
    ):
        assert result[field] is False

    c["connect"].assert_called_once_with(read_only=True)

    c["cursor"].execute.assert_any_call(
        service.PROBE_TARGET_SQL,
        ("recovery_check", "write_probe"),
    )

    c["cursor"].execute.assert_any_call(
        "SET TRANSACTION READ ONLY"
    )

    assert c["cursor"].execute.call_count == 4
    assert c["observe"].call_count == 2

    assert_cleanup(c)


@pytest.mark.parametrize(
    "rows",
    [
        [],
        [("v", True, True, True, False, False)],
        [("r", False, True, True, False, False)],
        [("r", True, False, True, False, False)],
        [("r", True, True, False, False, False)],
        [("r", True, True, True, True, False)],
        [("r", True, True, True, False, True)],
        [("r", True, True, 1, False, False)],
        [
            ("r", True, True, True, False, False),
            ("r", True, True, True, False, False),
        ],
    ],
)
def test_invalid_probe_target(probe_context, rows):
    c = probe_context
    c["cursor"].fetchall.return_value = rows

    with pytest.raises(PermissionError):
        c["execute"]()

    assert_cleanup(c)


@pytest.mark.parametrize(
    "field,value",
    [
        ("database_name", "other"),
        ("probe_schema", "public"),
        ("probe_table", "other"),
    ],
)
def test_unexpected_target(probe_context, field, value):
    c = probe_context

    request = c["request"].model_copy(
        update={field: value}
    )

    with pytest.raises(PermissionError):
        c["execute"](request=request)

    c["connect"].assert_not_called()


def test_wrong_system_identifier(probe_context):
    c = probe_context

    with pytest.raises(PermissionError):
        c["execute"](system_id="987654321")

    assert_cleanup(c)


def test_primary_replacement(probe_context):
    c = probe_context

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


def test_changed_sql_identity(probe_context):
    c = probe_context

    changed = list(c["identity"])
    changed[3] = "192.0.2.99"

    c["cursor"].fetchone.side_effect = [
        c["identity"],
        tuple(changed),
    ]

    with pytest.raises(PermissionError):
        c["execute"]()

    assert_cleanup(c)


def test_sql_error_cleanup(probe_context):
    c = probe_context

    c["cursor"].execute.side_effect = RuntimeError(
        "Synthetic SQL failure"
    )

    with pytest.raises(RuntimeError):
        c["execute"]()

    assert_cleanup(c)


def test_expired_observation(probe_context, monkeypatch):
    c = probe_context

    values = iter((100.0, 131.0))

    monkeypatch.setattr(
        service,
        "monotonic",
        lambda: next(values),
    )

    with pytest.raises(TimeoutError):
        c["execute"]()

    assert_cleanup(c)
