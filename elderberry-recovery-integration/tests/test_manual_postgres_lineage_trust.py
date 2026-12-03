"""Isolated durable lineage tests for manual recovery."""

import sqlite3
from copy import deepcopy
from datetime import datetime, timezone

import pytest

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
    PostgresLineageRepositoryError,
)

from test_postgres_lineage_repository import (
    observations,
)


TARGET = {
    "fencing_target_id": "test-fencing-target",
    "cluster_uid": "synthetic-manual-cluster",
    "database_target_id": "synthetic-postgres",
}


@pytest.fixture
def durable_lineage_context(
    tmp_path,
    monkeypatch,
    observations,
):
    directory = tmp_path / "manual-lineage"
    directory.mkdir(mode=0o700)
    directory.chmod(0o700)

    lock_directory = directory / "locks"
    lock_directory.mkdir(mode=0o700)

    path = directory / "integration-recovery.db"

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

    aws, onprem = deepcopy(observations)

    aws.update({
        "primary_lsn": "0/300",
        "current_wal_timeline": 1,
    })

    onprem.update({
        "receive_lsn": "0/300",
        "replay_lsn": "0/300",
        "receiver_timeline": 1,
        "receiver_status": "streaming",
    })

    try:
        with RecoveryProcessLock(lock_directory) as lock:
            repository = PostgresLineageRepository(
                connection=connection,
                process_lock=lock,
            )

            repository.install_schema()

            baseline = repository.record_pair(
                aws=aws,
                onprem=onprem,
                **TARGET,
            )

            yield {
                "connection": connection,
                "repository": repository,
                "baseline": baseline,
                "lock": lock,
                "path": path,
                "target": dict(TARGET),
            }
    finally:
        connection.close()


def load_baseline(context, **changes):
    arguments = {
        "baseline_id":
            context["baseline"].baseline_id,
        **context["target"],
    }

    arguments.update(changes)

    return context["repository"].load(
        **arguments
    )


def test_durable_manual_lineage(
    durable_lineage_context,
):
    c = durable_lineage_context
    baseline = load_baseline(c)

    assert baseline == c["baseline"]

    assert baseline.primary_wal_lsn == "0/300"
    assert baseline.standby_receive_lsn == "0/300"
    assert baseline.standby_replay_lsn == "0/300"
    assert baseline.wal_timeline == 1

    assert type(baseline.system_identifier) is str
    assert baseline.system_identifier.isdecimal()
    assert int(baseline.system_identifier) > 0

    assert (
        datetime.fromisoformat(baseline.recorded_at)
        <= datetime.now(timezone.utc)
    )

    assert not c["connection"].in_transaction


@pytest.mark.parametrize(
    "field",
    [
        "baseline_id",
        "fencing_target_id",
        "cluster_uid",
        "database_target_id",
    ],
)
def test_lineage_binding_mismatch(
    durable_lineage_context,
    field,
):
    with pytest.raises(
        PostgresLineageRepositoryError,
    ):
        load_baseline(
            durable_lineage_context,
            **{field: "different-target"},
        )


def test_lineage_read_is_immutable(
    durable_lineage_context,
):
    c = durable_lineage_context

    before = tuple(
        c["connection"].iterdump()
    )

    assert load_baseline(c) == c["baseline"]
    assert load_baseline(c) == c["baseline"]

    after = tuple(
        c["connection"].iterdump()
    )

    assert before == after
    assert not c["connection"].in_transaction


def test_lineage_storage_is_immutable(
    durable_lineage_context,
):
    c = durable_lineage_context
    connection = c["connection"]

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute(
            """
            UPDATE recovery_postgres_lineage_baselines
            SET payload_sha256 = 'modified'
            WHERE baseline_id = ?
            """,
            (c["baseline"].baseline_id,),
        )

    connection.rollback()

    assert load_baseline(c) == c["baseline"]


def test_lineage_active_transaction_blocked(
    durable_lineage_context,
):
    c = durable_lineage_context

    c["connection"].execute("BEGIN")

    try:
        with pytest.raises(
            (PermissionError, RuntimeError),
        ):
            load_baseline(c)
    finally:
        c["connection"].rollback()


def test_lineage_path_mismatch(
    durable_lineage_context,
    monkeypatch,
):
    c = durable_lineage_context

    monkeypatch.setenv(
        "ELDERBERRY_OPERATIONAL_LINEAGE_DB_PATH",
        str(c["path"].parent / "other.db"),
    )

    with pytest.raises(PermissionError):
        load_baseline(c)


def test_lineage_lock_loss(
    durable_lineage_context,
):
    c = durable_lineage_context

    c["lock"].release()

    try:
        with pytest.raises(
            (PermissionError, RuntimeError),
        ):
            load_baseline(c)
    finally:
        c["lock"].acquire()
