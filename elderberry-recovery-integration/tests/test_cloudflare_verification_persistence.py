import sqlite3

import pytest

from test_cloudflare_worker_readback_integration import (
    context,
    scenario,
    durable_dns,
    runtime_dns,
    canonical_runtime_dns,
    readback_context,
    trusted_runtime_config,
    service_scenario,
    service_target,
    updated,
    observation,
    install_readback,
    verify,
    snapshot,
    assert_receipt_unchanged,
    assert_hold_boundary,
    event_status,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.cloudflare_runtime_backend import (
    CloudflareRuntimeBackend,
)

from tools.run_recovery_worker import (
    run_runtime_cycle,
)


def evidence_count(data):

    return data["context"]["connection"].execute(
        """
        SELECT COUNT(*)
        FROM recovery_stage_evidence
        WHERE operation_id = ?
        """,
        (data["request"].operation_id,),
    ).fetchone()[0]


def assert_persistence_boundary(data):

    ctx = data["context"]
    connection = ctx["connection"]
    journal = ctx["journal"]

    ctx["lock"].assert_owned()

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert not connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall()

    assert connection.execute(
        """
        SELECT event_id
        FROM recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
        """
    ).fetchone()[0] == data["request"].event_id

    assert len(journal.list_locked_operations()) == 4

    for predecessor in data["predecessors"]:

        operation_id = predecessor.operation.operation_id

        assert journal.get_latest(
            operation_id
        ) == predecessor

        assert ctx["repository"].load(
            operation_id
        ) is not None


def install_storage_failure(data, mode):

    connection = data["context"]["connection"]

    assert not connection.in_transaction

    assert mode in ("evidence", "journal")

    assert not connection.execute(
        "SELECT name FROM sqlite_temp_master"
    ).fetchall()

    state = {
        "evidence_seen": False,
        "insert_order": [],
        "sql_order": [],
        "denied": [],
        "in_transaction": False,
    }

    def authorize(
        action,
        arg1,
        arg2,
        database,
        source,
    ):

        if action != sqlite3.SQLITE_INSERT:
            return sqlite3.SQLITE_OK

        if database != "main":
            return sqlite3.SQLITE_OK

        state["insert_order"].append(arg1)

        if state["denied"]:
            return sqlite3.SQLITE_OK

        if arg1 == "recovery_stage_evidence":

            state["evidence_seen"] = True

            if mode == "evidence":

                state["denied"].append(arg1)

                state["in_transaction"] = (
                    connection.in_transaction
                )

                return sqlite3.SQLITE_DENY

        if (
            mode == "journal"
            and arg1 == "recovery_execution_journal"
        ):

            state["denied"].append(arg1)

            state["in_transaction"] = (
                connection.in_transaction
            )

            return sqlite3.SQLITE_DENY

        return sqlite3.SQLITE_OK

    def trace(statement):

        normalized = statement.strip().upper()

        if normalized.startswith("INSERT"):

            if "RECOVERY_STAGE_EVIDENCE" in normalized:
                state["sql_order"].append(
                    "EVIDENCE_INSERT"
                )

            elif "RECOVERY_EXECUTION_JOURNAL" in normalized:
                state["sql_order"].append(
                    "JOURNAL_INSERT"
                )

        elif normalized.startswith("BEGIN"):
            state["sql_order"].append("BEGIN")

        elif normalized.startswith("ROLLBACK"):
            state["sql_order"].append("ROLLBACK")

        elif normalized.startswith("COMMIT"):
            state["sql_order"].append("COMMIT")

    connection.set_trace_callback(trace)

    connection.set_authorizer(authorize)

    return state


def assert_storage_failure_injected(data, mode, state):

    connection = data["context"]["connection"]

    connection.set_authorizer(None)
    connection.set_trace_callback(None)

    expected = {
        "evidence": "recovery_stage_evidence",
        "journal": "recovery_execution_journal",
    }

    if mode == "evidence":

        assert state["evidence_seen"], (
            "Verification evidence INSERT was not reached"
        )

    print(
        "Authorizer INSERT order:",
        state["insert_order"],
    )

    print(
        "SQLite transaction trace:",
        state["sql_order"],
    )

    print(
        "Denied INSERT:",
        state["denied"],
    )

    assert "ROLLBACK" in state["sql_order"], (
        "SQLite rollback was not observed"
    )

    assert state["denied"] == [
        expected[mode]
    ], state

    assert state["in_transaction"], (
        "Failure did not occur inside transaction"
    )

    assert not connection.in_transaction

    assert not connection.execute(
        "SELECT name FROM sqlite_temp_master"
    ).fetchall()

    print(
        "PASS: Actual storage failure injected:",
        expected[mode],
    )



@pytest.mark.parametrize(
    "mode",
    ["evidence", "journal"],
)
def test_verification_storage_failure_is_safe(
    readback_context,
    monkeypatch,
    mode,
):

    data = readback_context
    ctx = data["context"]
    journal = ctx["journal"]

    install_readback(
        data,
        monkeypatch,
        "confirmed",
    )

    receipt = data["store"].read(
        operation_id=data["request"].operation_id
    )

    assert evidence_count(data) == 0

    fault = install_storage_failure(data, mode)

    with pytest.raises(
        (
            sqlite3.DatabaseError,
            RuntimeError,
            PermissionError,
            ValueError,
        )
    ):
        verify(data)

    assert_storage_failure_injected(
        data, mode, fault,
    )

    history = journal.get_history(
        data["request"].operation_id
    )

    assert all(
        entry.status is not JournalStatus.VERIFIED
        for entry in history
    )

    assert evidence_count(data) == 0

    assert_hold_boundary(data)

    assert_receipt_unchanged(data, receipt)

    assert_persistence_boundary(data)

    assert data["calls"].count("readback") == 1
    assert data["calls"].count("adapter_close") == 1


@pytest.mark.parametrize(
    "mode",
    ["evidence", "journal"],
)
def test_storage_failure_cannot_retry(
    readback_context,
    monkeypatch,
    mode,
):

    data = readback_context

    install_readback(
        data,
        monkeypatch,
        "confirmed",
    )

    fault = install_storage_failure(data, mode)

    with pytest.raises(
        (
            sqlite3.DatabaseError,
            RuntimeError,
            PermissionError,
            ValueError,
        )
    ):
        verify(data)

    assert_storage_failure_injected(
        data, mode, fault,
    )

    assert_hold_boundary(data)

    before = snapshot(data)

    def deny_dispatch(*args, **kwargs):
        pytest.fail(
            "Dispatch after storage failure forbidden"
        )

    for _ in range(2):

        result = run_runtime_cycle(
            data["worker"],
            dispatch_provider=deny_dispatch,
        )

        assert result == {
            "reason": "EXISTING_EXECUTION_HELD",
            "state_transition": None,
            "stage": None,
            "operation_id": None,
            "dispatch_authorized": False,
            "promotion_authorized": False,
            "lock_release_authorized": False,
        }

        assert snapshot(data) == before

        assert_hold_boundary(data)

        assert data["calls"].count("readback") == 1

        assert data["calls"].count("adapter_close") == 1

    assert data["calls"].count("readback") == 1

    assert evidence_count(data) == 0

    assert_persistence_boundary(data)


def test_postcommit_verification_result_loss(
    readback_context,
    monkeypatch,
):

    data = readback_context
    ctx = data["context"]
    journal = ctx["journal"]

    install_readback(
        data,
        monkeypatch,
        "confirmed",
    )

    receipt = data["store"].read(
        operation_id=data["request"].operation_id
    )

    original = (
        CloudflareRuntimeBackend.verify_submission
    )

    calls = []

    def lose_result(self, **kwargs):

        entry = original(self, **kwargs)

        assert entry.status is JournalStatus.VERIFIED
        assert entry.revision == 3

        assert not ctx["connection"].in_transaction

        calls.append(entry)

        raise RuntimeError(
            "ISOLATED_POSTCOMMIT_RESULT_LOSS"
        )

    monkeypatch.setattr(
        CloudflareRuntimeBackend,
        "verify_submission",
        lose_result,
    )

    with pytest.raises(
        RuntimeError,
        match="ISOLATED_POSTCOMMIT_RESULT_LOSS",
    ):
        verify(data)

    assert len(calls) == 1

    latest = journal.get_latest(
        data["request"].operation_id
    )

    assert latest == calls[0]
    assert latest.status is JournalStatus.VERIFIED

    assert evidence_count(data) == 1

    assert ctx["repository"].load(
        data["request"].operation_id
    ) is not None

    assert event_status(data) == "RECOVERING"

    assert_receipt_unchanged(data, receipt)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        verify(data)

    assert snapshot(data) == before

    assert data["calls"].count("readback") == 1

    assert_persistence_boundary(data)
