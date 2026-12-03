import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from test_postgres_atomic_fencing_intent import (
    atomic_context,
    counts,
    snapshot,
)

from test_postgres_lineage_validation import (
    observations,
)

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
)

from app.services.postgres_prefencing_intent import (
    PreFencingIntentService,
)

from app.services.recovery_execution_journal import (
    restore_journal_request,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)


@pytest.fixture
def integrated_context(
    atomic_context,
    observations,
):
    data = atomic_context

    connection = data["connection"]
    lock = data["lock"]

    repository = PostgresLineageRepository(
        connection=connection,
        process_lock=lock,
    )

    repository.install_schema()

    targets = {
        "fencing_target_id": "isolated-aws",
        "cluster_uid": data["evidence"].cluster_uid,
        "database_target_id": "isolated-postgres",
    }

    aws, onprem = observations

    baseline = repository.record_pair(
        aws=aws,
        onprem=onprem,
        **targets,
    )

    # Synthetic test chronology:
    # baseline must precede the incident lock generation.
    acquired = datetime.now(timezone.utc)

    assert type(baseline.recorded_at) is str

    baseline_recorded_at = datetime.fromisoformat(
        baseline.recorded_at
    )

    assert baseline_recorded_at.tzinfo is not None

    assert (
        baseline_recorded_at.utcoffset()
        == timedelta(0)
    )

    assert baseline_recorded_at < acquired

    result = connection.execute(
        """
        UPDATE main.recovery_execution_locks
        SET acquired_at = ?
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
        """,
        (
            acquired.isoformat(),
            data["request"].event_id,
        ),
    )

    assert result.rowcount == 1
    connection.commit()

    current = dict(onprem)

    current["started_at"] = (
        datetime.now(timezone.utc).isoformat()
    )

    current["checked_at"] = (
        datetime.now(timezone.utc).isoformat()
    )

    arguments = {
        "event_id": data["request"].event_id,
        "incident_id": data["request"].incident_id,
        "lock_acquired_at": acquired,
        "baseline_id": baseline.baseline_id,
        "onprem": current,
        **targets,
    }

    service = PreFencingIntentService(
        connection=connection,
        process_lock=lock,
        max_baseline_age_seconds=60,
    )

    data.update(
        integrated_service=service,
        arguments=arguments,
        baseline=baseline,
    )

    assert counts(data) == (0, 0, 0, 0)

    return data


def submit(data, **changes):
    arguments = dict(data["arguments"])
    arguments.update(changes)

    return data["integrated_service"].record_intent(
        **arguments
    )


def verify(data, entry):
    operation = entry.operation
    arguments = data["arguments"]

    assert entry.status is JournalStatus.INTENT_RECORDED
    assert entry.revision == 0

    assert entry.executor is None
    assert entry.verifier is None

    assert operation.event_id == arguments["event_id"]

    assert operation.incident_id == (
        arguments["incident_id"]
    )

    assert operation.lock_acquired_at == (
        arguments["lock_acquired_at"]
    )

    evidence = data["trust"].load(
        fencing_operation_id=operation.operation_id,
    )

    assert evidence.attempt_id == operation.attempt_id

    assert evidence.event_id == operation.event_id

    assert evidence.incident_id == operation.incident_id

    assert evidence.cluster_uid == (
        arguments["cluster_uid"]
    )

    assert evidence.database_target_id == (
        arguments["database_target_id"]
    )

    assert evidence.system_identifier == (
        arguments["onprem"]["system_identifier"]
    )

    assert (
        operation.lock_acquired_at
        <= evidence.observed_at
        <= evidence.recorded_at
        <= operation.requested_at
        <= entry.recorded_at
    )

    assert evidence.evidence_reference == (
        "isolated:postgres-lineage:"
        + arguments["baseline_id"]
    )

    durable_operation, payload = (
        data["journal"].load_durable_request(
            operation_id=operation.operation_id,
        )
    )

    assert durable_operation == operation

    request = restore_journal_request(
        operation=durable_operation,
        request_json=payload,
    )

    assert request.target_id == (
        arguments["fencing_target_id"]
    )

    assert request.operation_id == (
        evidence.fencing_operation_id
    )

    assert data["journal"].get_history(
        operation.operation_id
    ) == (entry,)

    assert counts(data) == (1, 1, 1, 1)

    assert not data["connection"].in_transaction

    data["lock"].assert_owned()


def test_integrated_intent(integrated_context):
    data = integrated_context

    entry = submit(data)

    verify(data, entry)


@pytest.mark.parametrize("field", [
    "event_id",
    "incident_id",
    "baseline_id",
    "fencing_target_id",
    "cluster_uid",
    "database_target_id",
])
def test_invalid_context_blocks_all_writes(
    integrated_context,
    field,
):
    data = integrated_context
    before = snapshot(data)

    with pytest.raises(
        (PermissionError, ValueError, LookupError),
    ):
        submit(
            data,
            **{field: "unmatched-test-value"},
        )

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before


@pytest.mark.parametrize("field,value", [
    ("system_identifier", "987654321"),
    ("in_recovery", False),
    ("transaction_read_only", False),
    ("promotion_authorized", True),
    ("replication_authorized", True),
])
def test_invalid_observation_blocks_all_writes(
    integrated_context,
    field,
    value,
):
    data = integrated_context

    observation = dict(
        data["arguments"]["onprem"]
    )

    observation[field] = value

    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data, onprem=observation)

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before


def test_stale_observation_blocked(
    integrated_context,
):
    data = integrated_context

    observation = dict(
        data["arguments"]["onprem"]
    )

    old = (
        datetime.now(timezone.utc)
        - timedelta(seconds=31)
    ).isoformat()

    observation["started_at"] = old
    observation["checked_at"] = old

    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data, onprem=observation)

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before


def test_duplicate_attempt_blocked(
    integrated_context,
):
    data = integrated_context

    entry = submit(data)
    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data)

    assert snapshot(data) == before

    verify(data, entry)


@pytest.mark.parametrize("table", [
    "recovery_execution_operations",
    "recovery_execution_requests",
    "recovery_execution_journal",
])
def test_atomic_failure_rolls_back_all_records(
    integrated_context,
    table,
):
    data = integrated_context
    connection = data["connection"]

    connection.execute(
        f"""
        CREATE TEMP TRIGGER injected_intent_failure
        BEFORE INSERT ON main.{table}
        BEGIN
            SELECT RAISE(
                ABORT,
                'Integrated intent failure'
            );
        END
        """
    )

    before = snapshot(data)

    with pytest.raises(
        sqlite3.DatabaseError,
        match="Integrated intent failure",
    ):
        submit(data)

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before
    assert not connection.in_transaction

    data["lock"].assert_owned()


def test_postcommit_failure_blocks_new_attempt(
    integrated_context,
    monkeypatch,
):
    data = integrated_context

    service = data["integrated_service"]

    def fail_readback(**kwargs):
        raise RuntimeError(
            "Integrated postcommit failure"
        )

    with monkeypatch.context() as patch:
        patch.setattr(
            service._atomic._trust,
            "load",
            fail_readback,
        )

        with pytest.raises(
            RuntimeError,
            match="Integrated postcommit failure",
        ):
            submit(data)

    assert counts(data) == (1, 1, 1, 1)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data)

    assert snapshot(data) == before


def test_context_change_before_atomic_write(
    integrated_context,
    monkeypatch,
):
    data = integrated_context

    service = data["integrated_service"]

    original = (
        service._preparation.prepare_evidence
    )

    def prepare_then_close(**kwargs):
        evidence = original(**kwargs)

        result = data["connection"].execute(
            """
            UPDATE main.recovery_events
            SET incident_status = 'CLOSED'
            WHERE event_id = ?
            """,
            (evidence.event_id,),
        )

        assert result.rowcount == 1

        data["connection"].commit()

        return evidence

    monkeypatch.setattr(
        service._preparation,
        "prepare_evidence",
        prepare_then_close,
    )

    with pytest.raises(PermissionError):
        submit(data)

    assert counts(data) == (0, 0, 0, 0)

    data["lock"].assert_owned()


def test_active_transaction_preserved(
    integrated_context,
):
    data = integrated_context
    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            RuntimeError,
            match="Idle connection required",
        ):
            submit(data)

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert counts(data) == (0, 0, 0, 0)
