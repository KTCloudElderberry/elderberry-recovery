import sqlite3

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


def snapshot(data):
    return tuple(
        data["connection"].iterdump()
    )


def prepare(data, **changes):
    arguments = dict(data["arguments"])
    arguments.update(changes)

    return data["service"].prepare_evidence(
        **arguments
    )


def count(data):
    return data["connection"].execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_postgres_trust_evidence
        """
    ).fetchone()[0]


def test_prepare_returns_validated_evidence(
    attempt_context,
):
    data = attempt_context
    arguments = data["arguments"]

    before = snapshot(data)

    evidence = prepare(data)

    assert type(evidence) is PostgresTrustEvidence

    for field in (
        "event_id",
        "incident_id",
        "attempt_id",
        "fencing_operation_id",
        "lock_acquired_at",
        "cluster_uid",
        "database_target_id",
    ):
        assert getattr(evidence, field) == arguments[field]

    assert evidence.system_identifier == (
        arguments["onprem"]["system_identifier"]
    )

    assert (
        evidence.lock_acquired_at
        <= evidence.observed_at
        <= evidence.recorded_at
    )

    assert evidence.evidence_reference == (
        "isolated:postgres-lineage:"
        + arguments["baseline_id"]
    )

    assert snapshot(data) == before
    assert count(data) == 0
    assert not data["connection"].in_transaction

    data["lock"].assert_owned()


def test_prepare_does_not_call_repository_record(
    attempt_context,
    monkeypatch,
):
    data = attempt_context

    def forbidden(*args, **kwargs):
        pytest.fail(
            "Evidence preparation attempted persistence"
        )

    before = snapshot(data)

    monkeypatch.setattr(
        type(data["trust"]),
        "record",
        forbidden,
    )

    monkeypatch.setattr(
        type(data["trust"]),
        "_record_in_transaction",
        forbidden,
    )

    evidence = prepare(data)

    assert type(evidence) is PostgresTrustEvidence
    assert snapshot(data) == before
    assert count(data) == 0


def test_prepared_evidence_can_be_persisted(
    attempt_context,
):
    data = attempt_context

    evidence = prepare(data)

    assert count(data) == 0

    saved = data["trust"].record(
        evidence=evidence,
    )

    assert saved == evidence

    assert data["trust"].load(
        fencing_operation_id=(
            evidence.fencing_operation_id
        ),
    ) == evidence

    assert count(data) == 1


def test_existing_record_attempt_contract(
    attempt_context,
):
    data = attempt_context

    saved = submit(data)

    assert type(saved) is PostgresTrustEvidence

    assert data["trust"].load(
        fencing_operation_id=(
            saved.fencing_operation_id
        ),
    ) == saved

    assert count(data) == 1


@pytest.mark.parametrize("field", [
    "event_id",
    "incident_id",
    "baseline_id",
    "cluster_uid",
    "database_target_id",
    "fencing_target_id",
])
def test_invalid_context_does_not_persist(
    attempt_context,
    field,
):
    data = attempt_context
    before = snapshot(data)

    with pytest.raises(
        (PermissionError, ValueError, LookupError),
    ):
        prepare(
            data,
            **{field: "unmatched-test-value"},
        )

    assert snapshot(data) == before
    assert count(data) == 0


def test_lineage_mismatch_does_not_persist(
    attempt_context,
):
    data = attempt_context

    observation = dict(
        data["arguments"]["onprem"]
    )

    observation["system_identifier"] = "987654321"

    before = snapshot(data)

    with pytest.raises(PermissionError):
        prepare(data, onprem=observation)

    assert snapshot(data) == before
    assert count(data) == 0


def test_primary_observation_does_not_persist(
    attempt_context,
):
    data = attempt_context

    observation = dict(
        data["arguments"]["onprem"]
    )

    observation["in_recovery"] = False

    before = snapshot(data)

    with pytest.raises(PermissionError):
        prepare(data, onprem=observation)

    assert snapshot(data) == before
    assert count(data) == 0


def test_active_transaction_preserved(
    attempt_context,
):
    data = attempt_context
    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            RuntimeError,
            match="Idle connection required",
        ):
            prepare(data)

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert count(data) == 0


def test_preparation_performs_no_sql_writes(
    attempt_context,
):
    data = attempt_context
    connection = data["connection"]

    denied = []

    forbidden = {
        sqlite3.SQLITE_INSERT,
        sqlite3.SQLITE_UPDATE,
        sqlite3.SQLITE_DELETE,
        sqlite3.SQLITE_CREATE_TABLE,
        sqlite3.SQLITE_DROP_TABLE,
        sqlite3.SQLITE_ALTER_TABLE,
    }

    def authorize(action, *args):
        if action in forbidden:
            denied.append(action)
            return sqlite3.SQLITE_DENY

        return sqlite3.SQLITE_OK

    before = snapshot(data)

    connection.set_authorizer(authorize)

    try:
        evidence = prepare(data)
    finally:
        connection.set_authorizer(None)

    assert type(evidence) is PostgresTrustEvidence
    assert denied == []
    assert snapshot(data) == before
    assert count(data) == 0


def test_context_change_after_preparation_blocked(
    attempt_context,
    monkeypatch,
):
    data = attempt_context
    service = data["service"]
    connection = data["connection"]

    original = service.prepare_evidence

    def prepare_then_change_context(**kwargs):
        evidence = original(**kwargs)

        # Change only the isolated fixture event.
        result = connection.execute(
            """
            UPDATE main.recovery_events
            SET incident_status = 'CLOSED'
            WHERE event_id = ?
            """,
            (evidence.event_id,),
        )

        assert result.rowcount == 1

        connection.commit()

        return evidence

    monkeypatch.setattr(
        service,
        "prepare_evidence",
        prepare_then_change_context,
    )

    with pytest.raises(PermissionError):
        submit(data)

    assert count(data) == 0
    assert not connection.in_transaction

    data["lock"].assert_owned()
