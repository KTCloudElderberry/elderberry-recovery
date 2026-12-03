import sqlite3

import pytest

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)
from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
    PostgresLineageRepositoryError,
)
from app.services import postgres_live_lineage as live

from test_postgres_live_lineage import observation


TARGETS = {
    "fencing_target_id": "isolated-aws",
    "cluster_uid": "isolated-cluster",
    "database_target_id": "isolated-database",
}


@pytest.fixture
def storage(tmp_path):
    directory = tmp_path / "runtime-lock"
    directory.mkdir(mode=0o700)

    connection = sqlite3.connect(tmp_path / "recovery.sqlite3")
    connection.execute("PRAGMA foreign_keys=ON")

    try:
        with RecoveryProcessLock(directory) as lock:
            repository = PostgresLineageRepository(
                connection=connection,
                process_lock=lock,
            )

            repository.install_schema()

            yield connection, lock, repository
    finally:
        connection.close()


def test_collect_record_readback(
    storage, monkeypatch
):
    connection, lock, repository = storage

    monkeypatch.setattr(
        live,
        "observe_live_replication",
        observation,
    )

    baseline = live.record_live_lineage(
        connection=connection,
        process_lock=lock,
        **TARGETS,
    )

    restored = repository.load(
        baseline_id=baseline.baseline_id,
        **TARGETS,
    )

    assert restored == baseline
    assert restored.system_identifier == "123456789"
    assert not connection.in_transaction

    lock.assert_owned()


def test_invalid_lineage_not_persisted(
    storage, monkeypatch
):
    connection, lock, repository = storage

    def invalid(site):
        result = observation(site)

        if site == "onprem":
            result["system_identifier"] = "987654321"

        return result

    monkeypatch.setattr(
        live,
        "observe_live_replication",
        invalid,
    )

    with pytest.raises(PermissionError):
        live.record_live_lineage(
            connection=connection,
            process_lock=lock,
            **TARGETS,
        )

    count = connection.execute(
        "SELECT COUNT(*) FROM "
        "recovery_postgres_lineage_baselines"
    ).fetchone()[0]

    assert count == 0
    assert not connection.in_transaction


def test_wrong_target_readback_blocked(
    storage, monkeypatch
):
    connection, lock, repository = storage

    monkeypatch.setattr(
        live,
        "observe_live_replication",
        observation,
    )

    baseline = live.record_live_lineage(
        connection=connection,
        process_lock=lock,
        **TARGETS,
    )

    wrong = dict(TARGETS)
    wrong["cluster_uid"] = "unexpected-cluster"

    with pytest.raises(
        PostgresLineageRepositoryError,
        match="LINEAGE_TARGET_MISMATCH",
    ):
        repository.load(
            baseline_id=baseline.baseline_id,
            **wrong,
        )
