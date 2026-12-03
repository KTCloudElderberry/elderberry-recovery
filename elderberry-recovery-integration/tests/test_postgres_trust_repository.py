import sqlite3

from dataclasses import replace
from datetime import datetime, timezone, timedelta

import pytest

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.models.postgres_trust_evidence import (
    PostgresTrustEvidence,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
    UPDATE_SQL,
)


@pytest.fixture
def context(tmp_path):
    locks = tmp_path / "locks"
    locks.mkdir(mode=0o700)
    locks.chmod(0o700)

    lock = RecoveryProcessLock(locks)
    lock.acquire()

    path = tmp_path / "trust.sqlite3"

    connection = sqlite3.connect(path)
    connection.execute("PRAGMA foreign_keys=ON")

    repository = PostgresTrustRepository(
        connection=connection,
        process_lock=lock,
    )

    repository.install_schema()

    now = datetime.now(timezone.utc)

    evidence = PostgresTrustEvidence(
        event_id="test-event",
        incident_id="test-incident",
        attempt_id="test-attempt",
        fencing_operation_id="test-fencing",
        lock_acquired_at=now - timedelta(seconds=3),
        cluster_uid="test-cluster",
        database_target_id="test-database",
        system_identifier="123456789",
        observed_at=now - timedelta(seconds=2),
        recorded_at=now - timedelta(seconds=1),
        evidence_reference="test:isolated-observation",
    )

    try:
        yield repository, connection, lock, path, evidence

    finally:
        connection.close()
        lock.release()


def resolve_kwargs(evidence):
    return {
        "fencing_operation_id":
            evidence.fencing_operation_id,
        "event_id": evidence.event_id,
        "incident_id": evidence.incident_id,
        "attempt_id": evidence.attempt_id,
        "lock_acquired_at": evidence.lock_acquired_at,
        "cluster_uid": evidence.cluster_uid,
        "database_target_id":
            evidence.database_target_id,
        "fencing_requested_at":
            evidence.recorded_at + timedelta(seconds=1),
    }


def test_durable_roundtrip(context):
    repository, connection, lock, path, evidence = context

    assert repository.record(evidence=evidence) == evidence

    reopened = sqlite3.connect(path)
    reopened.execute("PRAGMA foreign_keys=ON")

    try:
        restored = PostgresTrustRepository(
            connection=reopened,
            process_lock=lock,
        )

        assert restored.load(
            fencing_operation_id=evidence.fencing_operation_id,
        ) == evidence

        assert restored.resolve(
            **resolve_kwargs(evidence)
        ) == evidence.system_identifier

    finally:
        reopened.close()


def test_schema_install_idempotent(context):
    repository, _, _, _, _ = context
    repository.install_schema()


def test_missing_evidence_blocked(context):
    repository, _, _, _, evidence = context

    with pytest.raises(PermissionError):
        repository.resolve(**resolve_kwargs(evidence))


def test_duplicate_evidence_blocked(context):
    repository, connection, _, _, evidence = context

    repository.record(evidence=evidence)

    with pytest.raises(sqlite3.IntegrityError):
        repository.record(evidence=evidence)

    assert not connection.in_transaction


def test_attempt_replacement_blocked(context):
    repository, _, _, _, evidence = context

    repository.record(evidence=evidence)

    with pytest.raises(sqlite3.IntegrityError):
        repository.record(
            evidence=replace(
                evidence,
                fencing_operation_id="different-operation",
                system_identifier="987654321",
            )
        )


@pytest.mark.parametrize("value", [
    None,
    "",
    "0",
    "-1",
    "01",
    "abc",
    "１２３",
    "18446744073709551616",
    123,
    True,
])
def test_invalid_system_identifier(context, value):
    _, _, _, _, evidence = context

    with pytest.raises(ValueError):
        replace(evidence, system_identifier=value)


@pytest.mark.parametrize("name", [
    "event_id",
    "incident_id",
    "attempt_id",
    "cluster_uid",
    "database_target_id",
    "fencing_operation_id",
])
def test_context_mismatch(context, name):
    repository, _, _, _, evidence = context

    repository.record(evidence=evidence)

    kwargs = resolve_kwargs(evidence)
    kwargs[name] = "different-value"

    with pytest.raises(PermissionError):
        repository.resolve(**kwargs)


def test_lock_timestamp_mismatch(context):
    repository, _, _, _, evidence = context

    repository.record(evidence=evidence)

    kwargs = resolve_kwargs(evidence)
    kwargs["lock_acquired_at"] -= timedelta(seconds=1)

    with pytest.raises(PermissionError):
        repository.resolve(**kwargs)


def test_naive_timestamp_blocked(context):
    _, _, _, _, evidence = context

    with pytest.raises(ValueError):
        replace(
            evidence,
            observed_at=evidence.observed_at.replace(
                tzinfo=None
            ),
        )


def test_observation_before_lock_blocked(context):
    _, _, _, _, evidence = context

    with pytest.raises(ValueError):
        replace(
            evidence,
            observed_at=(
                evidence.lock_acquired_at
                - timedelta(seconds=1)
            ),
        )


def test_stale_record_blocked(context):
    repository, _, _, _, evidence = context

    old = replace(
        evidence,
        lock_acquired_at=(
            evidence.lock_acquired_at
            - timedelta(minutes=5)
        ),
        observed_at=(
            evidence.observed_at
            - timedelta(minutes=5)
        ),
        recorded_at=(
            evidence.recorded_at
            - timedelta(minutes=5)
        ),
    )

    with pytest.raises(PermissionError):
        repository.record(evidence=old)


def test_future_record_blocked(context):
    repository, _, _, _, evidence = context

    future = replace(
        evidence,
        observed_at=(
            evidence.observed_at
            + timedelta(minutes=5)
        ),
        recorded_at=(
            evidence.recorded_at
            + timedelta(minutes=5)
        ),
    )

    with pytest.raises(PermissionError):
        repository.record(evidence=future)


def test_post_fencing_evidence_blocked(context):
    repository, _, _, _, evidence = context

    repository.record(evidence=evidence)

    kwargs = resolve_kwargs(evidence)
    kwargs["fencing_requested_at"] = (
        evidence.recorded_at - timedelta(seconds=1)
    )

    with pytest.raises(PermissionError):
        repository.resolve(**kwargs)


@pytest.mark.parametrize("statement", [
    """
    UPDATE recovery_postgres_trust_evidence
    SET payload_json = '{}'
    """,
    """
    DELETE FROM recovery_postgres_trust_evidence
    """,
])
def test_evidence_immutable(context, statement):
    repository, connection, _, _, evidence = context

    repository.record(evidence=evidence)

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute(statement)

    connection.rollback()

    assert repository.load(
        fencing_operation_id=evidence.fencing_operation_id
    ) == evidence


def test_digest_tampering_detected(context):
    repository, connection, _, _, evidence = context

    repository.record(evidence=evidence)

    connection.execute(
        "DROP TRIGGER recovery_postgres_trust_no_update"
    )

    connection.execute(
        """
        UPDATE recovery_postgres_trust_evidence
        SET payload_sha256 = ?
        """,
        ("0" * 64,),
    )

    connection.execute(UPDATE_SQL)
    connection.commit()

    with pytest.raises(PermissionError):
        repository.load(
            fencing_operation_id=evidence.fencing_operation_id
        )


def test_schema_tampering_detected(context):
    repository, connection, _, _, evidence = context

    repository.record(evidence=evidence)

    connection.execute(
        "DROP TRIGGER recovery_postgres_trust_no_delete"
    )

    connection.commit()

    with pytest.raises(PermissionError):
        repository.load(
            fencing_operation_id=evidence.fencing_operation_id
        )


def test_active_transaction_blocked(context):
    repository, connection, _, _, evidence = context

    connection.execute("BEGIN")

    try:
        with pytest.raises(RuntimeError):
            repository.record(evidence=evidence)

    finally:
        connection.rollback()


def test_foreign_keys_required(context):
    repository, connection, _, _, evidence = context

    connection.execute("PRAGMA foreign_keys=OFF")

    with pytest.raises(PermissionError):
        repository.record(evidence=evidence)


def test_memory_database_blocked(context):
    _, _, lock, _, _ = context

    connection = sqlite3.connect(":memory:")
    connection.execute("PRAGMA foreign_keys=ON")

    try:
        repository = PostgresTrustRepository(
            connection=connection,
            process_lock=lock,
        )

        with pytest.raises(PermissionError):
            repository.install_schema()

    finally:
        connection.close()



@pytest.mark.parametrize("conflict", [
    "operation",
    "attempt",
])
def test_insert_or_replace_blocked(context, conflict):
    repository, connection, _, _, evidence = context

    repository.record(evidence=evidence)

    if conflict == "operation":
        changed = replace(
            evidence,
            attempt_id="different-attempt",
            system_identifier="987654321",
        )
    else:
        changed = replace(
            evidence,
            fencing_operation_id="different-operation",
            system_identifier="987654321",
        )

    connection.execute("PRAGMA recursive_triggers=OFF")

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute(
            """
            INSERT OR REPLACE INTO
                recovery_postgres_trust_evidence
            (
                fencing_operation_id,
                event_id,
                incident_id,
                attempt_id,
                payload_json,
                payload_sha256
            )
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                changed.fencing_operation_id,
                changed.event_id,
                changed.incident_id,
                changed.attempt_id,
                changed.canonical_json(),
                changed.digest(),
            ),
        )

    connection.rollback()

    assert repository.load(
        fencing_operation_id=evidence.fencing_operation_id
    ) == evidence

    assert connection.execute(
        "SELECT COUNT(*) FROM recovery_postgres_trust_evidence"
    ).fetchone()[0] == 1
