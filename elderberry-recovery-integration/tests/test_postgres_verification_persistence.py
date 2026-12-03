"""Isolated PostgreSQL verification persistence failures.

Actual SQLite transaction, journal, receipt and evidence storage.
No live infrastructure operations.
"""

import sqlite3

import pytest

from test_postgres_worker_readback_hold import (
    context,
    trust_context,
    runtime_context,
    durable_receipt,
    readback_context,
    install_readback,
    verify,
    database_snapshot,
    assert_hold_boundary,
    assert_duplicate_blocked,
)

from test_postgres_worker_readback_integration import (
    assert_verified_boundary,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)


def evidence_count(data):
    return data["connection"].execute(
        """
        SELECT COUNT(*)
        FROM recovery_stage_evidence
        WHERE operation_id = ?
        """,
        (data["request"].operation_id,),
    ).fetchone()[0]


def assert_receipt_preserved(data):
    state, execution = data["repository"].load(
        request=data["request"],
    )

    assert state in (
        "COMMIT_RECORDED",
        "RECONCILE_REQUIRED",
    )

    assert execution == data["execution"]


def install_storage_failure(data, table):
    connection = data["connection"]

    denied = []

    statements = []

    def authorizer(
        action,
        argument1,
        argument2,
        database,
        source,
    ):
        if (
            action == sqlite3.SQLITE_INSERT
            and argument1 == table
            and database == "main"
            and not denied
        ):
            denied.append(argument1)

            return sqlite3.SQLITE_DENY

        return sqlite3.SQLITE_OK

    connection.set_trace_callback(
        statements.append
    )

    connection.set_authorizer(authorizer)

    return denied, statements


@pytest.mark.parametrize(
    "table",
    [
        "recovery_execution_journal",
        "recovery_stage_evidence",
    ],
)
def test_verification_storage_failure(
    readback_context,
    monkeypatch,
    table,
):
    data = readback_context

    install_readback(data, monkeypatch)

    connection = data["connection"]

    assert evidence_count(data) == 0

    denied, statements = (
        install_storage_failure(data, table)
    )

    try:
        with pytest.raises(sqlite3.DatabaseError):
            verify(data)

    finally:
        connection.set_authorizer(None)
        connection.set_trace_callback(None)

    assert denied == [table]

    assert data["calls"].count("readback") == 1

    normalized = [
        " ".join(
            statement.upper().split()
        )
        for statement in statements
    ]

    assert any(
        statement.startswith("ROLLBACK")
        for statement in normalized
    )

    if table == "recovery_stage_evidence":

        # Confirm that the journal insertion was
        # attempted before evidence storage failed.
        assert any(
            statement.startswith("INSERT")
            and "RECOVERY_EXECUTION_JOURNAL"
                in statement
            for statement in normalized
        )

    assert evidence_count(data) == 0

    latest = assert_hold_boundary(data)

    assert_receipt_preserved(data)

    assert_duplicate_blocked(data)

    assert assert_hold_boundary(data) == latest


@pytest.mark.parametrize(
    "table",
    [
        "recovery_execution_journal",
        "recovery_stage_evidence",
    ],
)
def test_storage_failure_no_automatic_retry(
    readback_context,
    monkeypatch,
    table,
):
    from tools.run_recovery_worker import (
        run_runtime_cycle,
    )

    data = readback_context

    install_readback(data, monkeypatch)

    connection = data["connection"]

    denied, _ = install_storage_failure(
        data, table
    )

    try:
        with pytest.raises(sqlite3.DatabaseError):
            verify(data)

    finally:
        connection.set_authorizer(None)
        connection.set_trace_callback(None)

    assert denied == [table]

    latest = assert_hold_boundary(data)

    before = database_snapshot(data)

    def forbidden_dispatch(**kwargs):
        pytest.fail(
            "HOLD must not authorize another dispatch"
        )

    expected = {
        "reason": "EXISTING_EXECUTION_HELD",
        "state_transition": None,
        "stage": None,
        "operation_id": None,
        "dispatch_authorized": False,
        "promotion_authorized": False,
        "lock_release_authorized": False,
    }

    for _ in range(2):

        result = run_runtime_cycle(
            data["worker"],
            dispatch_provider=forbidden_dispatch,
        )

        assert result == expected

        assert database_snapshot(data) == before

        assert data["calls"].count(
            "readback"
        ) == 1

        assert assert_hold_boundary(data) == latest

        assert evidence_count(data) == 0


def test_postcommit_verification_result_loss(
    readback_context,
    monkeypatch,
):
    data = readback_context

    install_readback(data, monkeypatch)

    original = PostgresWriteRuntime.verify_submission

    committed = []

    def lose_result(self, *args, **kwargs):

        entry = original(
            self,
            *args,
            **kwargs,
        )

        assert entry.status is JournalStatus.VERIFIED

        assert entry.revision == 3

        assert entry.operation.operation_id == (
            data["request"].operation_id
        )

        assert not data["connection"].in_transaction

        assert evidence_count(data) == 1

        committed.append(entry)

        raise RuntimeError(
            "ISOLATED_POSTGRES_POSTCOMMIT_RESULT_LOSS"
        )

    monkeypatch.setattr(
        PostgresWriteRuntime,
        "verify_submission",
        lose_result,
    )

    with pytest.raises(
        RuntimeError,
        match=(
            "^ISOLATED_POSTGRES_"
            "POSTCOMMIT_RESULT_LOSS$"
        ),
    ):
        verify(data)

    assert len(committed) == 1

    latest = assert_verified_boundary(data)

    assert latest == committed[0]

    assert evidence_count(data) == 1

    assert_receipt_preserved(data)

    before = database_snapshot(data)

    # Restore the actual backend method.
    monkeypatch.setattr(
        PostgresWriteRuntime,
        "verify_submission",
        original,
    )

    with pytest.raises(PermissionError):
        verify(data)

    assert database_snapshot(data) == before

    assert data["calls"].count("readback") == 1

    assert assert_verified_boundary(data) == latest

    assert evidence_count(data) == 1
