import json
from datetime import timedelta

import pytest

from app.db.manual_fencing_journal_source_guard import (
    assert_manual_fencing_sources,
)

from test_manual_fencing_journal import payload
from test_manual_fencing_journal_repository import context


@pytest.fixture
def bound_context(context):
    return context


def validate(context):
    connection, _, evidence, lock = context

    return assert_manual_fencing_sources(
        connection=connection,
        process_lock=lock,
        evidence=evidence,
    )


def test_valid_durable_sources(bound_context):
    connection = bound_context[0]
    connection.execute("BEGIN IMMEDIATE")
    validate(bound_context)
    connection.rollback()


def test_transaction_required(bound_context):
    with pytest.raises(RuntimeError):
        validate(bound_context)


@pytest.mark.parametrize("statement", [
    "DELETE FROM administrator_fencing_confirmations",
    "DELETE FROM administrator_persistent_fencing_attestations",
    "DELETE FROM manual_fencing_observations",
    "DELETE FROM recovery_execution_locks",
    "UPDATE recovery_events SET status = 'COMPLETED'",
    "UPDATE recovery_events SET incident_status = 'CLOSED'",
    "UPDATE manual_fencing_baseline_bindings "
    "SET baseline_id = 'different'",
    "UPDATE administrator_persistent_fencing_attestations "
    "SET write_block_confirmed = 0",
    "UPDATE administrator_persistent_fencing_attestations "
    "SET independently_verified = 1",
    "UPDATE manual_fencing_observations "
    "SET evidence_id = 'different'",
])
def test_invalid_source_rejected(bound_context, statement):
    connection = bound_context[0]
    connection.execute("BEGIN IMMEDIATE")
    connection.execute(statement)

    with pytest.raises(PermissionError):
        validate(bound_context)

    connection.rollback()


@pytest.mark.parametrize("field,value", [
    ("status", "FAIL"),
    ("aws_checks_complete", False),
    ("historical_wal_satisfied", False),
    ("execution_authorized", True),
    ("promotion_authorized", True),
])
def test_invalid_observation_rejected(
    bound_context,
    field,
    value,
):
    connection = bound_context[0]
    connection.execute("BEGIN IMMEDIATE")

    raw = connection.execute("""
        SELECT evidence_json
        FROM manual_fencing_observations
    """).fetchone()[0]

    observation = json.loads(raw)
    observation[field] = value

    connection.execute("""
        UPDATE manual_fencing_observations
        SET evidence_json = ?
    """, (json.dumps(observation),))

    with pytest.raises(PermissionError):
        validate(bound_context)

    connection.rollback()


def test_newer_observation_rejected(bound_context):
    connection, _, evidence, _ = bound_context
    connection.execute("BEGIN IMMEDIATE")

    connection.execute("""
        INSERT INTO manual_fencing_observations
        SELECT
            'newer-evidence',
            event_id,
            incident_id,
            baseline_id,
            target_id,
            ?,
            evidence_json
        FROM manual_fencing_observations
    """, (
        (
            evidence.observed_at
            + timedelta(milliseconds=1)
        ).isoformat(),
    ))

    with pytest.raises(
        PermissionError,
        match="FENCING_OBSERVATION_CHANGED",
    ):
        validate(bound_context)

    connection.rollback()


def test_lock_loss(bound_context):
    connection, _, _, lock = bound_context
    connection.execute("BEGIN IMMEDIATE")

    lock.assert_owned.side_effect = RuntimeError(
        "Lock lost"
    )

    with pytest.raises(RuntimeError, match="Lock lost"):
        validate(bound_context)

    connection.rollback()


@pytest.mark.parametrize("statement,reason", [
    (
        "DELETE FROM recovery_postgres_lineage_baselines",
        "FENCING_TARGET_BASELINE_UNAVAILABLE",
    ),
    (
        "UPDATE recovery_postgres_lineage_baselines "
        "SET fencing_target_id = ''",
        "FENCING_TARGET_BASELINE_UNAVAILABLE",
    ),
    (
        "UPDATE recovery_postgres_lineage_baselines "
        "SET fencing_target_id = 'different-target'",
        "FENCING_TARGET_MISMATCH",
    ),
    (
        "UPDATE manual_fencing_observations "
        "SET target_id = 'different-target'",
        "FENCING_TARGET_MISMATCH",
    ),
])
def test_fencing_target_binding(
    bound_context,
    statement,
    reason,
):
    connection = bound_context[0]

    connection.execute("BEGIN IMMEDIATE")

    try:
        connection.execute(statement)

        with pytest.raises(
            PermissionError,
            match=reason,
        ):
            validate(bound_context)

    finally:
        connection.rollback()


def test_target_mismatch_blocks_storage(bound_context):
    connection, repository, evidence, _ = bound_context

    connection.execute("BEGIN IMMEDIATE")

    try:
        connection.execute("""
            UPDATE manual_fencing_observations
            SET target_id = 'different-target'
        """)

        with pytest.raises(
            PermissionError,
            match="FENCING_TARGET_MISMATCH",
        ):
            repository._record_in_transaction(
                evidence=evidence
            )

        count = connection.execute("""
            SELECT COUNT(*)
            FROM manual_fencing_execution_journal
        """).fetchone()[0]

        assert count == 0

    finally:
        connection.rollback()
