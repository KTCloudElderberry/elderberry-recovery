import sqlite3

import pytest

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
    PostgresLineageRepositoryError,
    UPDATE_SQL,
)

from app.services.postgres_lineage_validation import (
    PostgresLineageError,
)

from test_postgres_lineage_validation import (
    observations,
    IDENTITY,
)


TARGET = {
    "fencing_target_id": "aws-test",
    "cluster_uid": "cnpg-test",
    "database_target_id": "postgres-test",
}


@pytest.fixture
def context(tmp_path):
    directory = tmp_path / "locks"
    directory.mkdir(mode=0o700)
    directory.chmod(0o700)

    lock = RecoveryProcessLock(directory)
    lock.acquire()

    path = tmp_path / "lineage.sqlite3"
    connection = sqlite3.connect(path)

    try:
        connection.execute("PRAGMA foreign_keys=ON")

        repository = PostgresLineageRepository(
            connection=connection,
            process_lock=lock,
        )

        repository.install_schema()

        yield repository, connection, lock, path

    finally:
        connection.close()
        lock.release()


def record(context, observations):
    repository = context[0]
    aws, onprem = observations

    return repository.record_pair(
        aws=aws,
        onprem=onprem,
        **TARGET,
    )


def load(repository, baseline, **changes):
    target = dict(TARGET)
    target.update(changes)

    return repository.load(
        baseline_id=baseline.baseline_id,
        **target,
    )


def count(connection):
    return connection.execute(
        """
        SELECT COUNT(*)
        FROM recovery_postgres_lineage_baselines
        """
    ).fetchone()[0]


def test_durable_baseline(context, observations):
    baseline = record(context, observations)

    assert baseline.system_identifier == IDENTITY
    assert load(context[0], baseline) == baseline
    assert count(context[1]) == 1


def test_reopen_database(context, observations):
    baseline = record(context, observations)
    _, _, lock, path = context

    connection = sqlite3.connect(path)

    try:
        connection.execute("PRAGMA foreign_keys=ON")

        repository = PostgresLineageRepository(
            connection=connection,
            process_lock=lock,
        )

        assert load(repository, baseline) == baseline

    finally:
        connection.close()


def test_append_only_baselines(context, observations):
    first = record(context, observations)
    second = record(context, observations)

    assert first.baseline_id != second.baseline_id
    assert count(context[1]) == 2
    assert load(context[0], first) == first
    assert load(context[0], second) == second


def test_idempotent_schema(context, observations):
    baseline = record(context, observations)

    context[0].install_schema()

    assert load(context[0], baseline) == baseline
    assert count(context[1]) == 1


@pytest.mark.parametrize("field", tuple(TARGET))
def test_target_mismatch(
    context, observations, field,
):
    baseline = record(context, observations)

    with pytest.raises(
        PostgresLineageRepositoryError,
        match="LINEAGE_TARGET_MISMATCH",
    ):
        load(
            context[0],
            baseline,
            **{field: "different-target"},
        )


def test_missing_baseline(context):
    with pytest.raises(
        PostgresLineageRepositoryError,
        match="LINEAGE_BASELINE_UNAVAILABLE",
    ):
        context[0].load(
            baseline_id="missing",
            **TARGET,
        )


def test_invalid_pair_not_persisted(
    context, observations,
):
    observations[1]["system_identifier"] = "999"

    with pytest.raises(PostgresLineageError):
        record(context, observations)

    assert count(context[1]) == 0


@pytest.mark.parametrize("value", [
    None, "", " ", "invalid target", 123,
])
def test_invalid_target(
    context, observations, value,
):
    with pytest.raises(
        PostgresLineageRepositoryError,
    ):
        context[0].record_pair(
            aws=observations[0],
            onprem=observations[1],
            **dict(TARGET, cluster_uid=value),
        )

    assert count(context[1]) == 0


@pytest.mark.parametrize("statement", [
    """
    UPDATE recovery_postgres_lineage_baselines
    SET payload_json = '{}'
    """,
    """
    DELETE FROM recovery_postgres_lineage_baselines
    """,
    """
    INSERT OR REPLACE INTO
        recovery_postgres_lineage_baselines
    SELECT *
    FROM recovery_postgres_lineage_baselines
    """,
])
def test_immutable_storage(
    context, observations, statement,
):
    baseline = record(context, observations)
    connection = context[1]

    connection.execute("PRAGMA recursive_triggers=OFF")

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute(statement)

    connection.rollback()

    assert load(context[0], baseline) == baseline
    assert count(connection) == 1


def test_digest_tamper(context, observations):
    baseline = record(context, observations)
    connection = context[1]

    connection.execute(
        "DROP TRIGGER recovery_lineage_no_update"
    )

    connection.execute(
        """
        UPDATE recovery_postgres_lineage_baselines
        SET payload_json = '{}'
        """
    )

    connection.execute(UPDATE_SQL)
    connection.commit()

    with pytest.raises(
        PostgresLineageRepositoryError,
        match="LINEAGE_DIGEST_MISMATCH",
    ):
        load(context[0], baseline)


def test_schema_tamper(context, observations):
    baseline = record(context, observations)

    context[1].execute(
        "DROP TRIGGER recovery_lineage_no_delete"
    )

    with pytest.raises(
        PostgresLineageRepositoryError,
        match="LINEAGE_SCHEMA_MISMATCH",
    ):
        load(context[0], baseline)


def test_unexpected_trigger(context, observations):
    baseline = record(context, observations)

    context[1].execute(
        """
        CREATE TRIGGER unexpected_lineage_trigger
        AFTER INSERT ON recovery_postgres_lineage_baselines
        BEGIN
            SELECT 1;
        END
        """
    )

    with pytest.raises(
        PostgresLineageRepositoryError,
        match="UNEXPECTED_LINEAGE_TRIGGER",
    ):
        load(context[0], baseline)


def test_active_transaction(context, observations):
    baseline = record(context, observations)
    connection = context[1]

    before = tuple(connection.iterdump())

    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match=r"^Idle connection required$",
        ):
            load(context[0], baseline)

        assert connection.in_transaction
        assert tuple(connection.iterdump()) == before

    finally:
        connection.rollback()

    assert not connection.in_transaction
    assert load(context[0], baseline) == baseline
    assert tuple(connection.iterdump()) == before
    context[2].assert_owned()


def test_foreign_keys_disabled(context, observations):
    baseline = record(context, observations)

    context[1].execute("PRAGMA foreign_keys=OFF")

    with pytest.raises(PermissionError):
        load(context[0], baseline)


def test_temporary_shadow(context, observations):
    baseline = record(context, observations)

    context[1].execute(
        """
        CREATE TEMP TABLE
            recovery_postgres_lineage_baselines (
                baseline_id TEXT
            )
        """
    )

    with pytest.raises(PermissionError):
        load(context[0], baseline)


def test_read_only_lookup(context, observations):
    baseline = record(context, observations)
    connection = context[1]

    before = tuple(connection.iterdump())

    assert load(context[0], baseline) == baseline

    assert tuple(connection.iterdump()) == before
    assert not connection.in_transaction


def test_no_recovery_authority(context, observations):
    baseline = record(context, observations)

    for field in (
        "fencing_authorized",
        "promotion_authorized",
        "write_authorized",
        "lock_release_authorized",
    ):
        assert not hasattr(baseline, field)


@pytest.mark.parametrize(
    "opened,locked,expected",
    [
        (False, False, True),
        (True, False, False),
        (False, True, False),
        (True, True, False),
    ],
)
def test_atomic_idle_policy_70c3(
    context, observations, opened, locked, expected
):
    from app.db.postgres_lineage_repository import (
        PostgresLineageRepositoryError,
    )

    repository = context[0]
    connection = repository._connection

    connection.execute(
        "CREATE TABLE IF NOT EXISTS recovery_events "
        "(incident_status TEXT)"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS recovery_execution_locks "
        "(lock_name TEXT)"
    )

    if opened:
        connection.execute(
            "INSERT INTO recovery_events "
            "VALUES ('OPEN')"
        )

    if locked:
        connection.execute(
            "INSERT INTO recovery_execution_locks "
            "VALUES ('GLOBAL_RECOVERY')"
        )

    connection.commit()

    before = connection.execute(
        "SELECT COUNT(*) "
        "FROM recovery_postgres_lineage_baselines"
    ).fetchone()[0]

    original = repository.record_pair

    def guarded(**kwargs):
        return original(
            **kwargs,
            require_idle_incident=True,
        )

    repository.record_pair = guarded

    try:
        if expected:
            record(context, observations)
        else:
            with pytest.raises(
                PostgresLineageRepositoryError,
                match="LINEAGE_INCIDENT_NOT_IDLE",
            ):
                record(context, observations)
    finally:
        repository.record_pair = original

    after = connection.execute(
        "SELECT COUNT(*) "
        "FROM recovery_postgres_lineage_baselines"
    ).fetchone()[0]

    assert after == before + int(expected)
    assert not connection.in_transaction
