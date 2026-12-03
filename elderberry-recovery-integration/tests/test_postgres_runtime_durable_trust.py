from pathlib import Path
from tempfile import TemporaryDirectory

import sqlite3

import pytest

from test_atomic_successor_transition import (
    context,
)

from test_postgres_journal_trust_integration import (
    trust_context,
    save_trust,
    dispatch,
    submit_result,
    snapshot,
    IDENTITY,
)

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)


@pytest.fixture
def runtime_context(trust_context):
    data = trust_context

    original = data["context"]["connection"]
    lock = data["context"]["lock"]

    lock.assert_owned()

    assert not original.in_transaction

    # Copy only the isolated synthetic test database.
    # Use an execution database path accepted by the
    # existing runtime database security policy.
    with TemporaryDirectory(
        prefix="pytest-elderberry-durable-trust-",
        dir="/tmp",
    ) as directory:

        path = Path(directory) / "recovery.sqlite3"

        connection = sqlite3.connect(path)

        try:
            original.backup(connection)

            connection.execute(
                "PRAGMA foreign_keys=ON"
            )

            assert not connection.in_transaction

            runtime = PostgresWriteRuntime(
                connection=connection,
                process_lock=lock,
            )

            yield {
                "data": data,
                "original": original,
                "connection": connection,
                "lock": lock,
                "runtime": runtime,
                "request": data["write"],
                "path": path,
            }

        finally:
            connection.close()


def synchronize(data):
    original = data["original"]
    connection = data["connection"]

    data["lock"].assert_owned()

    assert not original.in_transaction
    assert not connection.in_transaction

    original.backup(connection)

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] == 1


def enable_isolated_runtime(monkeypatch, data):
    # Process-local pytest configuration only.
    # No environment file or service configuration changes.
    monkeypatch.setenv(
        "ELDERBERRY_DB_PATH",
        str(data["path"]),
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


def database_snapshot(data):
    return tuple(
        data["connection"].iterdump()
    )


def assert_unchanged(data, before):
    assert database_snapshot(data) == before
    assert not data["connection"].in_transaction
    data["lock"].assert_owned()


def test_runtime_dispatching_durable_identity(
    runtime_context,
    monkeypatch,
):
    data = runtime_context

    save_trust(data["data"])
    dispatch(data["data"])

    synchronize(data)
    enable_isolated_runtime(monkeypatch, data)

    before = database_snapshot(data)

    assert data["runtime"]._trusted_system_identifier(
        request=data["request"],
    ) == IDENTITY

    assert_unchanged(data, before)


def test_runtime_result_durable_identity(
    runtime_context,
    monkeypatch,
):
    data = runtime_context

    save_trust(data["data"])
    dispatch(data["data"])
    submit_result(data["data"])

    synchronize(data)
    enable_isolated_runtime(monkeypatch, data)

    before = database_snapshot(data)

    assert data["runtime"]._trusted_system_identifier(
        request=data["request"],
    ) == IDENTITY

    assert data["runtime"]._assert_trusted_readback_identity(
        request=data["request"],
        expected_system_identifier=IDENTITY,
    ) == IDENTITY

    assert_unchanged(data, before)


def test_runtime_missing_durable_trust(
    runtime_context,
    monkeypatch,
):
    data = runtime_context

    dispatch(data["data"])

    synchronize(data)
    enable_isolated_runtime(monkeypatch, data)

    before = database_snapshot(data)

    with pytest.raises(PermissionError):
        data["runtime"]._trusted_system_identifier(
            request=data["request"],
        )

    assert_unchanged(data, before)


def test_runtime_wrong_cluster_trust(
    runtime_context,
    monkeypatch,
):
    data = runtime_context

    save_trust(
        data["data"],
        cluster_uid="different-cluster",
    )

    dispatch(data["data"])

    synchronize(data)
    enable_isolated_runtime(monkeypatch, data)

    before = database_snapshot(data)

    with pytest.raises(PermissionError):
        data["runtime"]._trusted_system_identifier(
            request=data["request"],
        )

    assert_unchanged(data, before)


def test_runtime_readback_mismatch(
    runtime_context,
    monkeypatch,
):
    data = runtime_context

    save_trust(data["data"])
    dispatch(data["data"])
    submit_result(data["data"])

    synchronize(data)
    enable_isolated_runtime(monkeypatch, data)

    before = database_snapshot(data)

    with pytest.raises(
        PermissionError,
        match="POSTGRES_TRUSTED_READBACK_IDENTITY_MISMATCH",
    ):
        data["runtime"]._assert_trusted_readback_identity(
            request=data["request"],
            expected_system_identifier="987654321",
        )

    assert_unchanged(data, before)


@pytest.mark.parametrize("flag", [
    "ELDERBERRY_AUTO_RECOVERY_ENABLED",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED",
])
def test_runtime_disabled_with_valid_trust(
    runtime_context,
    monkeypatch,
    flag,
):
    data = runtime_context

    save_trust(data["data"])
    dispatch(data["data"])

    synchronize(data)
    enable_isolated_runtime(monkeypatch, data)

    # Establish that the durable evidence is valid first.
    assert data["runtime"]._trusted_system_identifier(
        request=data["request"],
    ) == IDENTITY

    monkeypatch.setenv(flag, "false")

    before = database_snapshot(data)

    with pytest.raises(PermissionError):
        data["runtime"]._trusted_system_identifier(
            request=data["request"],
        )

    assert_unchanged(data, before)


def test_runtime_reopen_durable_identity(
    runtime_context,
    monkeypatch,
):
    data = runtime_context

    save_trust(data["data"])
    dispatch(data["data"])
    submit_result(data["data"])

    synchronize(data)
    enable_isolated_runtime(monkeypatch, data)

    before = database_snapshot(data)

    reopened = sqlite3.connect(data["path"])

    try:
        reopened.execute(
            "PRAGMA foreign_keys=ON"
        )

        replacement = PostgresWriteRuntime(
            connection=reopened,
            process_lock=data["lock"],
        )

        assert replacement._trusted_system_identifier(
            request=data["request"],
        ) == IDENTITY

        assert not reopened.in_transaction

    finally:
        reopened.close()

    assert_unchanged(data, before)
