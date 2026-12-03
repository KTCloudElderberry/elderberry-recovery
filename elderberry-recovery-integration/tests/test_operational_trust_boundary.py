import sqlite3

import pytest

from app.core.recovery_process_lock import RecoveryProcessLock
from app.db.postgres_trust_repository import PostgresTrustRepository


@pytest.fixture
def storage(tmp_path, monkeypatch):
    directory = tmp_path / "runtime"
    directory.mkdir(mode=0o700)

    locks = tmp_path / "locks"
    locks.mkdir(mode=0o700)

    monkeypatch.setenv(
        "ELDERBERRY_OPERATIONAL_TRUST_ENABLED",
        "true",
    )

    with RecoveryProcessLock(locks) as lock:

        def open_repository(
            filename="integration-recovery.db",
            mode=0o600,
        ):
            path = directory / filename
            connection = sqlite3.connect(path)
            path.chmod(mode)
            connection.execute("PRAGMA foreign_keys=ON")

            monkeypatch.setenv(
                "ELDERBERRY_OPERATIONAL_TRUST_DB_PATH",
                str(path.resolve()),
            )

            repository = PostgresTrustRepository(
                connection=connection,
                process_lock=lock,
            )

            return repository, connection, path

        yield open_repository


def test_valid_operational_path(storage):
    repository, connection, _ = storage()

    try:
        repository._guard()
        assert not connection.in_transaction
    finally:
        connection.close()


@pytest.mark.parametrize(
    "filename,mode",
    [
        ("recovery.db", 0o600),
        ("unknown.db", 0o600),
        ("integration-recovery.db", 0o644),
        ("integration-recovery.db", 0o666),
    ],
)
def test_invalid_operational_path(storage, filename, mode):
    repository, connection, _ = storage(filename, mode)

    try:
        with pytest.raises(PermissionError):
            repository._guard()
    finally:
        connection.close()


def test_missing_configured_path(storage, monkeypatch):
    repository, connection, _ = storage()

    try:
        monkeypatch.delenv(
            "ELDERBERRY_OPERATIONAL_TRUST_DB_PATH",
        )

        with pytest.raises(PermissionError):
            repository._guard()
    finally:
        connection.close()


def test_wrong_configured_path(storage, monkeypatch):
    repository, connection, path = storage()

    try:
        monkeypatch.setenv(
            "ELDERBERRY_OPERATIONAL_TRUST_DB_PATH",
            str(path.parent / "wrong.db"),
        )

        with pytest.raises(PermissionError):
            repository._guard()
    finally:
        connection.close()


def test_symlink_rejected(storage, monkeypatch):
    repository, connection, path = storage()

    try:
        alias = path.parent / "alias"
        alias.symlink_to(path)

        monkeypatch.setenv(
            "ELDERBERRY_OPERATIONAL_TRUST_DB_PATH",
            str(alias),
        )

        with pytest.raises(PermissionError):
            repository._guard()
    finally:
        connection.close()


def test_unsafe_parent_directory(storage):
    repository, connection, path = storage()

    try:
        path.parent.chmod(0o777)

        with pytest.raises(PermissionError):
            repository._guard()
    finally:
        path.parent.chmod(0o700)
        connection.close()


def test_foreign_keys_required(storage):
    repository, connection, _ = storage()

    try:
        connection.execute("PRAGMA foreign_keys=OFF")

        with pytest.raises(PermissionError):
            repository._guard()
    finally:
        connection.close()


def test_attached_database_rejected(storage):
    repository, connection, _ = storage()

    try:
        connection.execute(
            "ATTACH DATABASE ':memory:' AS other"
        )

        with pytest.raises(PermissionError):
            repository._guard()
    finally:
        connection.close()


def test_active_transaction_rejected(storage):
    repository, connection, _ = storage()

    try:
        connection.execute("BEGIN")

        with pytest.raises(RuntimeError):
            repository._guard()
    finally:
        connection.rollback()
        connection.close()
