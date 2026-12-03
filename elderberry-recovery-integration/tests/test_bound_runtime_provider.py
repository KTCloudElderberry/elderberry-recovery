from inspect import signature

import pytest

from test_recovery_runtime_assembly import (
    config,
    dependencies,
)

from app.services.recovery_bound_runtime import (
    BoundRuntimeProvider,
)

from tools.run_recovery_worker import main


def prepare(dependencies):
    values = dict(dependencies)
    cfg = values.pop("runtime_config")
    values.pop("postgres_identity_provider")
    values.pop("dns_execution_provider")
    return cfg, values


def test_worker_binding(dependencies):
    cfg, values = prepare(dependencies)

    provider = BoundRuntimeProvider(
        runtime_config=cfg,
        dependencies=values,
    )

    bound = signature(main).bind(
        **provider.main_kwargs()
    )

    assert bound.arguments["runtime_config"] is cfg
    assert bound.arguments["dispatch_provider"] is provider


@pytest.mark.parametrize(
    "name",
    sorted(BoundRuntimeProvider.REQUIRED),
)
def test_missing_dependency(dependencies, name):
    cfg, values = prepare(dependencies)
    values.pop(name)

    with pytest.raises(ValueError):
        BoundRuntimeProvider(
            runtime_config=cfg,
            dependencies=values,
        )


@pytest.mark.parametrize(
    "name",
    sorted(BoundRuntimeProvider.REQUIRED),
)
def test_null_dependency(dependencies, name):
    cfg, values = prepare(dependencies)
    values[name] = None

    with pytest.raises(ValueError):
        BoundRuntimeProvider(
            runtime_config=cfg,
            dependencies=values,
        )


def test_unknown_dependency(dependencies):
    cfg, values = prepare(dependencies)
    values["unexpected"] = object()

    with pytest.raises(ValueError):
        BoundRuntimeProvider(
            runtime_config=cfg,
            dependencies=values,
        )


import sqlite3
from unittest.mock import Mock

import app.services.recovery_bound_runtime as runtime


@pytest.fixture
def bound_provider(dependencies):
    cfg, values = prepare(dependencies)
    return BoundRuntimeProvider(
        runtime_config=cfg,
        dependencies=values,
    )


@pytest.fixture
def connection():
    conn = sqlite3.connect(":memory:")
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
    finally:
        conn.close()


def test_actual_provider_binding(
    bound_provider, connection, monkeypatch, tmp_path
):
    from app.core.recovery_process_lock import (
        RecoveryProcessLock,
    )

    directory = tmp_path / "runtime-lock"
    directory.mkdir(mode=0o700)

    successor = object()
    captured = {}
    result = object()

    def assemble(**kwargs):
        captured.update(kwargs)
        assembly = Mock()
        assembly.dispatch_provider.return_value = result
        captured["assembly"] = assembly
        return assembly

    monkeypatch.setattr(
        runtime, "build_runtime_assembly", assemble
    )

    with RecoveryProcessLock(directory.resolve()) as lock:

        lock.assert_owned()

        actual = bound_provider(
            successor=successor,
            connection=connection,
            process_lock=lock,
        )

        assert actual is result

        postgres = captured["postgres_identity_provider"]
        dns = captured["dns_execution_provider"]

        assert type(postgres) is runtime.JournalPostgresTrustProvider
        assert type(dns) is runtime.RuntimeDNSEvidenceProvider

        assert postgres._connection is connection
        assert postgres._process_lock is lock
        assert dns.connection is connection
        assert dns.process_lock is lock

        captured["assembly"].dispatch_provider.assert_called_once_with(
            successor=successor,
            connection=connection,
            process_lock=lock,
        )

        lock.assert_owned()

        assert not connection.in_transaction


def test_active_transaction_blocked(
    bound_provider, connection
):
    connection.execute("BEGIN")

    with pytest.raises(RuntimeError, match="Idle"):
        bound_provider(
            successor=object(),
            connection=connection,
            process_lock=Mock(unsafe=True),
        )


def test_foreign_keys_disabled_blocked(
    bound_provider, connection
):
    connection.execute("PRAGMA foreign_keys=OFF")

    with pytest.raises(RuntimeError, match="Foreign keys"):
        bound_provider(
            successor=object(),
            connection=connection,
            process_lock=Mock(unsafe=True),
        )


def test_unowned_lock_blocked(
    bound_provider, connection
):
    lock = Mock(unsafe=True)
    lock.assert_owned.side_effect = PermissionError(
        "Lock not owned"
    )

    with pytest.raises(PermissionError, match="Lock not owned"):
        bound_provider(
            successor=object(),
            connection=connection,
            process_lock=lock,
        )


def test_invalid_connection_blocked(bound_provider):
    with pytest.raises(TypeError, match="Invalid worker"):
        bound_provider(
            successor=object(),
            connection=object(),
            process_lock=Mock(unsafe=True),
        )
