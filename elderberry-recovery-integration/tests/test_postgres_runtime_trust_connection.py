import sqlite3
from pathlib import Path

from datetime import datetime, timezone
from unittest.mock import Mock
from uuid import uuid4

import pytest

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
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

    from tempfile import TemporaryDirectory

    database_directory = TemporaryDirectory(
        prefix="pytest-elderberry-runtime-trust-",
        dir="/tmp",
    )

    database_path = (
        Path(database_directory.name)
        / "recovery.sqlite3"
    )

    connection = sqlite3.connect(database_path)

    connection.execute("PRAGMA foreign_keys=ON")

    runtime = PostgresWriteRuntime(
        connection=connection,
        process_lock=lock,
    )

    request = PostgresWriteRequest(
        event_id=str(uuid4()),
        incident_id=str(uuid4()),
        operation_id=str(uuid4()),
        promotion_operation_id=str(uuid4()),
        fencing_operation_id=str(uuid4()),
        kubernetes_cluster_id="onprem",
        namespace="database",
        cluster_name="example-db-onprem",
        cluster_uid="test-cluster",
        primary_instance="example-db-onprem-1",
        database_target_id="onprem-postgres",
        database_name="coupon",
        probe_schema="recovery_check",
        probe_table="write_probe",
        probe_token="a" * 64,
        requested_at=datetime.now(timezone.utc),
    )

    try:
        yield runtime, connection, lock, request

    finally:
        connection.close()
        lock.release()
        database_directory.cleanup()


def test_disabled_runtime_blocks_provider(
    context,
    monkeypatch,
):
    runtime, _, _, request = context

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "false",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "false",
    )

    resolve = Mock()

    monkeypatch.setattr(
        JournalPostgresTrustProvider,
        "resolve",
        resolve,
    )

    with pytest.raises(PermissionError):
        runtime._trusted_system_identifier(
            request=request,
        )

    resolve.assert_not_called()


def test_concrete_provider_connection(
    context,
    monkeypatch,
):
    runtime, connection, lock, request = context

    guard = Mock()

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        guard,
    )

    calls = []

    def resolve(self, *, request):
        assert type(self) is JournalPostgresTrustProvider
        assert self._connection is connection
        assert self._process_lock is lock

        calls.append(request)

        return "123456789"

    monkeypatch.setattr(
        JournalPostgresTrustProvider,
        "resolve",
        resolve,
    )

    assert runtime._trusted_system_identifier(
        request=request,
    ) == "123456789"

    assert calls == [request]
    assert guard.call_count == 2


@pytest.mark.parametrize("identity", [
    None,
    123,
    True,
    "",
    "0",
    "0123",
    "-1",
    "1.5",
    " 123",
    "123 ",
    "１２３",
    "18446744073709551616",
    "9" * 100,
])
def test_invalid_provider_identity_blocked(
    context,
    monkeypatch,
    identity,
):
    runtime, _, _, request = context

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        Mock(),
    )

    monkeypatch.setattr(
        JournalPostgresTrustProvider,
        "resolve",
        lambda self, **kwargs: identity,
    )

    with pytest.raises(
        PermissionError,
        match="Invalid trusted PostgreSQL system identifier",
    ):
        runtime._trusted_system_identifier(
            request=request,
        )


@pytest.mark.parametrize("identity", [
    "1",
    "123456789",
    "18446744073709551615",
])
def test_valid_canonical_identity(
    context,
    monkeypatch,
    identity,
):
    runtime, _, _, request = context

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        Mock(),
    )

    monkeypatch.setattr(
        JournalPostgresTrustProvider,
        "resolve",
        lambda self, **kwargs: identity,
    )

    assert runtime._trusted_system_identifier(
        request=request,
    ) == identity


def test_provider_failure_propagates(
    context,
    monkeypatch,
):
    runtime, _, _, request = context

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        Mock(),
    )

    monkeypatch.setattr(
        JournalPostgresTrustProvider,
        "resolve",
        Mock(
            side_effect=PermissionError(
                "Missing durable trust evidence"
            ),
        ),
    )

    with pytest.raises(
        PermissionError,
        match="Missing durable trust evidence",
    ):
        runtime._trusted_system_identifier(
            request=request,
        )


def test_readback_uses_same_provider(
    context,
    monkeypatch,
):
    runtime, _, _, request = context

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        Mock(),
    )

    resolve = Mock(
        return_value="123456789",
    )

    monkeypatch.setattr(
        JournalPostgresTrustProvider,
        "resolve",
        resolve,
    )

    assert runtime._trusted_system_identifier(
        request=request,
    ) == "123456789"

    assert runtime._assert_trusted_readback_identity(
        request=request,
        expected_system_identifier="123456789",
    ) == "123456789"

    with pytest.raises(
        PermissionError,
        match="POSTGRES_TRUSTED_READBACK_IDENTITY_MISMATCH",
    ):
        runtime._assert_trusted_readback_identity(
            request=request,
            expected_system_identifier="987654321",
        )

    assert resolve.call_count == 3


def test_real_provider_rejects_missing_journal(
    context,
    monkeypatch,
):
    runtime, connection, _, request = context

    # Bypass runtime feature flags only in this isolated test.
    # The concrete journal provider is not mocked.
    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        Mock(),
    )

    before = connection.execute(
        "SELECT name, sql FROM main.sqlite_master"
    ).fetchall()

    with pytest.raises((
        PermissionError,
        RuntimeError,
        sqlite3.Error,
        ValueError,
    )):
        runtime._trusted_system_identifier(
            request=request,
        )

    after = connection.execute(
        "SELECT name, sql FROM main.sqlite_master"
    ).fetchall()

    assert before == after
    assert not connection.in_transaction
