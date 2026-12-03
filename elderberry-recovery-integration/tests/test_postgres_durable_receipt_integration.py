"""Isolated durable PostgreSQL receipt and trust integration."""

from datetime import datetime, timezone

import pytest

import test_postgres_write_verifier as postgres

from test_postgres_runtime_durable_trust import (
    context,
    trust_context,
    runtime_context,
    synchronize,
    enable_isolated_runtime,
    database_snapshot,
    save_trust,
    dispatch,
    IDENTITY,
)

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    JournalExecutionOutcome,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.services.postgres_write_submission import (
    PostgresWriteSubmissionRepository,
)

from app.services.postgres_journal_trust_provider import (
    JournalPostgresTrustProvider,
)


def now():
    return datetime.now(timezone.utc)


@pytest.fixture
def durable_receipt(runtime_context, monkeypatch):
    data = runtime_context

    original = data["data"]

    evidence = save_trust(original)

    dispatched = dispatch(original)

    synchronize(data)

    enable_isolated_runtime(monkeypatch, data)

    connection = data["connection"]
    lock = data["lock"]

    repository = PostgresWriteSubmissionRepository(
        connection=connection,
        process_lock=lock,
    )

    repository.install_schema()

    journal = RecoveryExecutionJournalRepository(
        connection=connection,
    )

    provider = JournalPostgresTrustProvider(
        connection=connection,
        process_lock=lock,
    )

    assert journal.get_latest(
        data["request"].operation_id
    ) == dispatched

    assert repository.load(
        request=data["request"],
    ) is None

    data.update({
        "repository": repository,
        "journal": journal,
        "provider": provider,
        "trust_evidence": evidence,
        "dispatched": dispatched,
        "original_snapshot": tuple(
            data["original"].iterdump()
        ),
    })

    yield data

    assert tuple(
        data["original"].iterdump()
    ) == data["original_snapshot"]


def commit_execution(data):
    request = data["request"]

    execution = postgres.committed.__wrapped__(
        request
    )

    values = execution.model_dump()

    values.update({
        "executor": "live:postgres-writer",
        "completed_at": now(),
        "evidence_reference": (
            "live:postgres-write:"
            + request.operation_id
        ),
    })

    return type(execution).model_validate(values)


def persist_commit(data):
    request = data["request"]

    repository = data["repository"]

    repository.reserve(request=request)

    execution = commit_execution(data)

    repository.record_commit(
        request=request,
        result=execution,
    )

    assert repository.load(
        request=request,
    ) == ("COMMIT_RECORDED", execution)

    return execution


def persist_result(data, execution):
    entry = JournalEntry(
        operation=data["dispatched"].operation,
        status=JournalStatus.RESULT_RECORDED,
        revision=2,
        recorded_at=now(),
        outcome=JournalExecutionOutcome(
            execution.status.value
        ),
        executor=execution.executor,
        execution_completed_at=execution.completed_at,
        execution_evidence_reference=(
            execution.evidence_reference
        ),
        reason="Isolated durable PostgreSQL result",
    )

    data["journal"].append_entry(
        entry,
        expected_revision=1,
    )

    assert data["journal"].get_latest(
        data["request"].operation_id
    ) == entry

    return entry


def assert_boundary(data, latest):
    connection = data["connection"]

    journal = data["journal"]

    request = data["request"]

    assert journal.get_latest(
        request.operation_id
    ) == latest

    entries = journal.list_locked_operations()

    assert entries == (
        data["data"]["fencing"],
        data["data"]["promotion"],
        latest,
    )

    for predecessor in entries[:2]:

        assert predecessor.status is (
            JournalStatus.VERIFIED
        )

        assert predecessor.revision == 3

    row = connection.execute(
        """
        SELECT status
        FROM recovery_events
        WHERE event_id = ?
        """,
        (request.event_id,),
    ).fetchone()

    assert row is not None
    assert row[0] == "RECOVERING"

    data["lock"].assert_owned()

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []


def test_durable_commit_and_trust(durable_receipt):
    data = durable_receipt

    execution = persist_commit(data)

    submitted = persist_result(data, execution)

    before = database_snapshot(data)

    assert data["runtime"]._trusted_system_identifier(
        request=data["request"],
    ) == IDENTITY

    assert data["provider"](
        operation=submitted.operation,
        submitted=submitted,
    ) == IDENTITY

    assert data["repository"].load(
        request=data["request"],
    ) == ("COMMIT_RECORDED", execution)

    assert database_snapshot(data) == before

    assert_boundary(data, submitted)


def test_commit_without_journal_result(
    durable_receipt,
):
    data = durable_receipt

    execution = persist_commit(data)

    assert data["repository"].load(
        request=data["request"],
    ) == ("COMMIT_RECORDED", execution)

    assert_boundary(
        data,
        data["dispatched"],
    )

    # A durable commit alone must not mark
    # the journal as independently verified.
    assert data["journal"].get_latest(
        data["request"].operation_id
    ).revision == 1


def test_duplicate_reservation_blocked(
    durable_receipt,
):
    data = durable_receipt

    request = data["request"]

    data["repository"].reserve(
        request=request,
    )

    before = database_snapshot(data)

    with pytest.raises(PermissionError):

        data["repository"].reserve(
            request=request,
        )

    assert database_snapshot(data) == before

    assert_boundary(
        data,
        data["dispatched"],
    )


def test_duplicate_commit_blocked(
    durable_receipt,
):
    data = durable_receipt

    execution = persist_commit(data)

    before = database_snapshot(data)

    with pytest.raises(RuntimeError):

        data["repository"].record_commit(
            request=data["request"],
            result=execution,
        )

    assert database_snapshot(data) == before

    assert_boundary(
        data,
        data["dispatched"],
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("executor", "untrusted-writer"),
        ("evidence_reference", "untrusted:receipt"),
    ],
)
def test_invalid_commit_receipt_blocked(
    durable_receipt,
    field,
    value,
):
    data = durable_receipt

    request = data["request"]

    data["repository"].reserve(
        request=request,
    )

    execution = commit_execution(data)

    before = database_snapshot(data)

    with pytest.raises(ValueError):

        invalid = execution.model_copy(
            update={field: value}
        )

        data["repository"].record_commit(
            request=request,
            result=invalid,
        )

    assert database_snapshot(data) == before

    assert data["repository"].load(
        request=request,
    ) == ("SUBMISSION_STARTED", None)

    assert_boundary(
        data,
        data["dispatched"],
    )


def test_commit_without_reservation_blocked(
    durable_receipt,
):
    data = durable_receipt

    execution = commit_execution(data)

    before = database_snapshot(data)

    with pytest.raises(RuntimeError):

        data["repository"].record_commit(
            request=data["request"],
            result=execution,
        )

    assert database_snapshot(data) == before

    assert data["repository"].load(
        request=data["request"],
    ) is None

    assert_boundary(
        data,
        data["dispatched"],
    )


def test_receipt_reconcile_blocks_new_reservation(
    durable_receipt,
):
    data = durable_receipt

    request = data["request"]

    execution = persist_commit(data)

    data["repository"].mark_reconcile_required(
        request=request,
    )

    assert data["repository"].load(
        request=request,
    ) == ("RECONCILE_REQUIRED", execution)

    before = database_snapshot(data)

    with pytest.raises(PermissionError):

        data["repository"].reserve(
            request=request,
        )

    assert database_snapshot(data) == before

    assert_boundary(
        data,
        data["dispatched"],
    )


def test_reopened_repository_preserves_commit(
    durable_receipt,
):
    data = durable_receipt

    execution = persist_commit(data)

    submitted = persist_result(data, execution)

    before = database_snapshot(data)

    import sqlite3

    connection = sqlite3.connect(data["path"])

    try:
        connection.execute(
            "PRAGMA foreign_keys=ON"
        )

        repository = PostgresWriteSubmissionRepository(
            connection=connection,
            process_lock=data["lock"],
        )

        provider = JournalPostgresTrustProvider(
            connection=connection,
            process_lock=data["lock"],
        )

        assert repository.load(
            request=data["request"],
        ) == ("COMMIT_RECORDED", execution)

        assert provider(
            operation=submitted.operation,
            submitted=submitted,
        ) == IDENTITY

        assert not connection.in_transaction

    finally:
        connection.close()

    assert database_snapshot(data) == before

    assert_boundary(data, submitted)
