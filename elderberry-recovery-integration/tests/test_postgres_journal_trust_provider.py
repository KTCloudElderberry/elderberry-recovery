import sqlite3

from types import SimpleNamespace

import pytest

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.services.postgres_journal_trust_provider import (
    JournalPostgresTrustProvider,
)


@pytest.fixture
def context(tmp_path):
    locks = tmp_path / "locks"
    locks.mkdir(mode=0o700)
    locks.chmod(0o700)

    lock = RecoveryProcessLock(locks)
    lock.acquire()

    connection = sqlite3.connect(
        tmp_path / "recovery.sqlite3"
    )

    connection.execute("PRAGMA foreign_keys=ON")

    provider = JournalPostgresTrustProvider(
        connection=connection,
        process_lock=lock,
    )

    try:
        yield provider, connection, lock

    finally:
        connection.close()
        lock.release()


def test_provider_rejects_untyped_request(context):
    provider, _, _ = context

    with pytest.raises(TypeError):
        provider.resolve(
            request=SimpleNamespace(
                operation_id="untrusted"
            )
        )


@pytest.mark.parametrize("invalid_request", [
    None,
    {},
    "test-operation",
    object(),
])
def test_invalid_request_blocked(context, invalid_request):
    provider, _, _ = context

    with pytest.raises(TypeError):
        provider.resolve(request=invalid_request)


def test_invalid_factory_context_blocked(context):
    provider, _, _ = context

    with pytest.raises(PermissionError):
        provider(
            operation=None,
            submitted=None,
        )


def test_foreign_keys_required(context):
    provider, connection, _ = context

    connection.execute("PRAGMA foreign_keys=OFF")

    with pytest.raises(PermissionError):
        provider.resolve(request=None)


def test_active_transaction_blocked(context):
    provider, connection, _ = context

    connection.execute("BEGIN")

    try:
        with pytest.raises(RuntimeError):
            provider.resolve(request=None)

        assert connection.in_transaction

    finally:
        connection.rollback()


def test_temp_schema_blocked(context):
    provider, connection, _ = context

    connection.execute(
        "CREATE TEMP TABLE unrelated_shadow (id INTEGER)"
    )

    with pytest.raises(PermissionError):
        provider.resolve(request=None)


def test_attached_database_blocked(context):
    provider, connection, _ = context

    connection.execute(
        "ATTACH DATABASE ':memory:' AS additional"
    )

    with pytest.raises(PermissionError):
        provider.resolve(request=None)


def test_memory_database_blocked(context):
    _, _, lock = context

    connection = sqlite3.connect(":memory:")
    connection.execute("PRAGMA foreign_keys=ON")

    try:
        provider = JournalPostgresTrustProvider(
            connection=connection,
            process_lock=lock,
        )

        with pytest.raises(PermissionError):
            provider.resolve(request=None)

    finally:
        connection.close()


def test_empty_predecessor_history_blocked():
    with pytest.raises(PermissionError):
        JournalPostgresTrustProvider._assert_verified_history(
            (),
            None,
        )


def test_untyped_predecessor_history_blocked():
    with pytest.raises(PermissionError):
        JournalPostgresTrustProvider._assert_verified_history(
            [],
            object(),
        )


def test_provider_does_not_install_schema(context):
    provider, connection, _ = context

    before = connection.execute(
        "SELECT name, sql FROM main.sqlite_master"
    ).fetchall()

    with pytest.raises(TypeError):
        provider.resolve(request=None)

    after = connection.execute(
        "SELECT name, sql FROM main.sqlite_master"
    ).fetchall()

    assert before == after
    assert not connection.in_transaction
