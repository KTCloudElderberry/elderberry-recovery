import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from test_postgres_prefencing_trust import (
    attempt_context,
    submit,
)

from test_postgres_lineage_repository import context
from test_postgres_lineage_validation import observations
from test_postgres_prefencing_context import durable_context

from app.models.postgres_trust_evidence import (
    PostgresTrustEvidence,
)


@pytest.fixture
def transaction_context(attempt_context):
    data = attempt_context
    arguments = data["arguments"]

    now = datetime.now(timezone.utc)

    evidence = PostgresTrustEvidence(
        event_id=arguments["event_id"],
        incident_id=arguments["incident_id"],
        attempt_id=arguments["attempt_id"],
        fencing_operation_id=(
            arguments["fencing_operation_id"]
        ),
        lock_acquired_at=arguments["lock_acquired_at"],
        cluster_uid=arguments["cluster_uid"],
        database_target_id=arguments["database_target_id"],
        system_identifier=(
            arguments["onprem"]["system_identifier"]
        ),
        observed_at=now,
        recorded_at=now,
        evidence_reference="isolated:transaction-test",
    )

    data["evidence"] = evidence

    return data


def count(data):
    return data["connection"].execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_postgres_trust_evidence
        """
    ).fetchone()[0]


def insert(data):
    return data["trust"]._record_in_transaction(
        evidence=data["evidence"],
    )


def read(data):
    return data["trust"]._load_in_transaction(
        fencing_operation_id=(
            data["evidence"].fencing_operation_id
        )
    )


def test_internal_insert_requires_transaction(
    transaction_context,
):
    data = transaction_context

    with pytest.raises(
        RuntimeError,
        match="Active trust transaction required",
    ):
        insert(data)

    assert count(data) == 0


def test_internal_read_requires_transaction(
    transaction_context,
):
    with pytest.raises(
        RuntimeError,
        match="Active trust transaction required",
    ):
        read(transaction_context)


def test_internal_insert_preserves_transaction(
    transaction_context,
):
    data = transaction_context
    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        assert insert(data) == data["evidence"]
        assert read(data) == data["evidence"]

        assert connection.in_transaction
        assert count(data) == 1

    finally:
        connection.rollback()

    assert count(data) == 0


def test_uncommitted_evidence_not_visible(
    transaction_context,
):
    data = transaction_context
    connection = data["connection"]

    observer = sqlite3.connect(data["path"])

    try:
        connection.execute("BEGIN IMMEDIATE")

        insert(data)

        assert observer.execute(
            """
            SELECT COUNT(*)
            FROM recovery_postgres_trust_evidence
            """
        ).fetchone()[0] == 0

        connection.commit()

        assert observer.execute(
            """
            SELECT COUNT(*)
            FROM recovery_postgres_trust_evidence
            """
        ).fetchone()[0] == 1

    finally:
        if connection.in_transaction:
            connection.rollback()

        observer.close()


def test_caller_commit_persists_evidence(
    transaction_context,
):
    data = transaction_context
    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        insert(data)
        connection.commit()

    finally:
        if connection.in_transaction:
            connection.rollback()

    assert data["trust"].load(
        fencing_operation_id=(
            data["evidence"].fencing_operation_id
        )
    ) == data["evidence"]


def test_companion_write_failure_rolls_back(
    transaction_context,
):
    data = transaction_context
    connection = data["connection"]

    connection.execute(
        """
        CREATE TABLE transaction_companion (
            id TEXT PRIMARY KEY
        )
        """
    )

    connection.execute(
        """
        INSERT INTO transaction_companion
        VALUES ('existing')
        """
    )

    connection.commit()

    before = tuple(connection.iterdump())

    with pytest.raises(sqlite3.IntegrityError):
        connection.execute("BEGIN IMMEDIATE")

        try:
            insert(data)

            connection.execute(
                """
                INSERT INTO transaction_companion
                VALUES ('existing')
                """
            )

            connection.commit()

        except BaseException:
            connection.rollback()
            raise

    assert tuple(connection.iterdump()) == before
    assert count(data) == 0
    assert not connection.in_transaction

    data["lock"].assert_owned()


def test_duplicate_does_not_commit_caller(
    transaction_context,
):
    data = transaction_context
    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        insert(data)

        with pytest.raises(
            (PermissionError, sqlite3.IntegrityError),
        ):
            insert(data)

        assert connection.in_transaction
        assert count(data) == 1

    finally:
        connection.rollback()

    assert count(data) == 0


def test_public_record_still_rejects_active_transaction(
    transaction_context,
):
    data = transaction_context
    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            RuntimeError,
            match=r"^Idle connection required$",
        ):
            data["trust"].record(
                evidence=data["evidence"],
            )

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert count(data) == 0


def test_public_load_still_rejects_active_transaction(
    transaction_context,
):
    data = transaction_context

    evidence = submit(data)

    connection = data["connection"]

    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match=r"^Idle connection required$",
        ):
            data["trust"].load(
                fencing_operation_id=(
                    evidence.fencing_operation_id
                )
            )

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert count(data) == 1


def test_internal_guard_rejects_disabled_foreign_keys(
    transaction_context,
):
    data = transaction_context
    connection = data["connection"]

    connection.execute("PRAGMA foreign_keys=OFF")
    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            PermissionError,
            match="Foreign keys required",
        ):
            insert(data)

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert count(data) == 0


def test_internal_guard_rejects_attached_database(
    transaction_context,
):
    data = transaction_context
    connection = data["connection"]

    connection.execute(
        "ATTACH DATABASE ':memory:' AS other"
    )

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            PermissionError,
            match="Attached databases prohibited",
        ):
            insert(data)

    finally:
        connection.rollback()
        connection.execute("DETACH DATABASE other")

    assert count(data) == 0
