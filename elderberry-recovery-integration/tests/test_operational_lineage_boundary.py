import sqlite3

import pytest

from test_postgres_lineage_repository import context

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
)


@pytest.fixture
def operational(context, tmp_path, monkeypatch):
    _, _, lock, _ = context

    path = tmp_path / "recovery.db"
    connection = sqlite3.connect(path)
    path.chmod(0o600)

    connection.execute("PRAGMA foreign_keys=ON")

    monkeypatch.setenv(
        "ELDERBERRY_OPERATIONAL_LINEAGE_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_OPERATIONAL_LINEAGE_DB_PATH",
        str(path.resolve()),
    )

    repository = PostgresLineageRepository(
        connection=connection,
        process_lock=lock,
    )

    try:
        yield repository, connection, path
    finally:
        connection.close()


def test_operational_schema(operational):
    repository, connection, _ = operational
    repository.install_schema()
    repository._assert_schema()
    assert not connection.in_transaction


def test_wrong_path(operational, monkeypatch):
    repository, _, path = operational

    monkeypatch.setenv(
        "ELDERBERRY_OPERATIONAL_LINEAGE_DB_PATH",
        str(path.parent / "wrong.db"),
    )

    with pytest.raises(PermissionError):
        repository._guard()


def test_insecure_permissions(operational):
    repository, _, path = operational
    path.chmod(0o644)

    with pytest.raises(PermissionError):
        repository._guard()


def test_foreign_keys_disabled(operational):
    repository, connection, _ = operational
    connection.execute("PRAGMA foreign_keys=OFF")

    with pytest.raises(PermissionError):
        repository._guard()


def test_attached_database(operational):
    repository, connection, _ = operational
    connection.execute("ATTACH DATABASE ':memory:' AS extra")

    with pytest.raises(PermissionError):
        repository._guard()


def test_active_transaction(operational):
    repository, connection, _ = operational
    connection.execute("BEGIN")

    with pytest.raises(RuntimeError):
        repository._guard()

    connection.rollback()


def test_missing_config(operational, monkeypatch):
    repository, _, _ = operational

    monkeypatch.delenv(
        "ELDERBERRY_OPERATIONAL_LINEAGE_DB_PATH"
    )

    with pytest.raises(PermissionError):
        repository._guard()



@pytest.mark.parametrize(
    "filename,mode,accepted",
    [
        ("integration-recovery.db", 0o600, True),
        ("recovery.db", 0o600, True),
        ("unknown.db", 0o600, False),
        ("integration-recovery.db", 0o644, False),
        ("integration-recovery.db", 0o666, False),
    ],
)
def test_integration_lineage_path(
    context,
    tmp_path,
    monkeypatch,
    filename,
    mode,
    accepted,
):
    _, _, lock, _ = context

    directory = tmp_path / "integration-boundary"
    directory.mkdir(mode=0o700)

    path = directory / filename

    connection = sqlite3.connect(path)

    try:
        path.chmod(mode)
        connection.execute("PRAGMA foreign_keys=ON")

        monkeypatch.setenv(
            "ELDERBERRY_OPERATIONAL_LINEAGE_ENABLED",
            "true",
        )

        monkeypatch.setenv(
            "ELDERBERRY_OPERATIONAL_LINEAGE_DB_PATH",
            str(path.resolve()),
        )

        repository = PostgresLineageRepository(
            connection=connection,
            process_lock=lock,
        )

        if accepted:
            repository.install_schema()
            repository._assert_schema()
            repository._guard()
        else:
            with pytest.raises(PermissionError):
                repository._guard()

        assert not connection.in_transaction

    finally:
        connection.close()


def test_integration_lineage_wrong_configured_path(
    context,
    tmp_path,
    monkeypatch,
):
    _, _, lock, _ = context

    path = tmp_path / "integration-recovery.db"
    connection = sqlite3.connect(path)

    try:
        path.chmod(0o600)
        connection.execute("PRAGMA foreign_keys=ON")

        monkeypatch.setenv(
            "ELDERBERRY_OPERATIONAL_LINEAGE_ENABLED",
            "true",
        )

        monkeypatch.setenv(
            "ELDERBERRY_OPERATIONAL_LINEAGE_DB_PATH",
            str(tmp_path / "recovery.db"),
        )

        repository = PostgresLineageRepository(
            connection=connection,
            process_lock=lock,
        )

        with pytest.raises(PermissionError):
            repository._guard()

    finally:
        connection.close()
