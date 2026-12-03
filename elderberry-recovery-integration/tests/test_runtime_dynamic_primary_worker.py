"""Isolated runtime promotion-to-write advancement tests."""

import pytest

from app.models.recovery_execution_journal import (
    STAGE_ORDER,
    JournalStatus,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.services.recovery_execution_journal import (
    restore_journal_request,
)

from tools.run_recovery_worker import (
    run_runtime_cycle,
)

from test_runtime_dynamic_primary import (
    context,
    promoted,
    snapshot,
    assert_boundary,
)


@pytest.fixture
def runtime_primary(promoted, monkeypatch):
    data = promoted
    ctx = data["context"]

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    worker._connection = ctx["connection"]
    worker._process_lock = ctx["lock"]

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_MUTATIONS_ENABLED",
        "false",
    )

    calls = []

    def fencing_boundary(self, *, request):
        assert self is worker

        assert request == data["promotion"]

        ctx["lock"].assert_owned()

        assert not ctx["connection"].in_transaction

        calls.append(request.operation_id)

    monkeypatch.setattr(
        AutomaticRecoveryWorker,
        "_assert_external_service_live_interlock",
        fencing_boundary,
    )

    data["worker"] = worker
    data["fencing_calls"] = calls

    return data


def cycle(data, fields=None, dispatch_provider=None):
    if fields is None:
        fields = dict(data["fields"])

    return run_runtime_cycle(
        data["worker"],
        successor_targets={
            STAGE_ORDER[2].value: fields,
        },
        dispatch_provider=dispatch_provider,
    )


def deny_dispatch(**kwargs):
    pytest.fail("Unexpected successor dispatch")


def assert_predecessors(data):
    ctx = data["context"]

    for entry in (
        data["fencing"],
        data["entry"],
    ):
        operation_id = entry.operation.operation_id

        assert ctx["journal"].get_latest(
            operation_id
        ) == entry

        assert entry.status is JournalStatus.VERIFIED

        assert entry.revision == 3

    ctx["lock"].assert_owned()

    assert not ctx["connection"].in_transaction

    assert ctx["connection"].execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert ctx["connection"].execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []


def assert_successor(data, result):
    ctx = data["context"]

    assert result["reason"] == (
        "VERIFIED_STAGE_SUCCESSOR_RECORDED"
    )

    assert result["next_stage"] == (
        STAGE_ORDER[2].value
    )

    assert result["completed"] is False

    assert result["lock_release_authorized"] is False

    entries = ctx["journal"].list_locked_operations()

    assert len(entries) == 3

    assert entries[:2] == (
        data["fencing"],
        data["entry"],
    )

    successor = entries[-1]

    assert successor.status is (
        JournalStatus.INTENT_RECORDED
    )

    assert successor.revision == 0

    operation_id = successor.operation.operation_id

    assert result["next_operation_id"] == operation_id

    operation, raw = (
        ctx["journal"].load_durable_request(
            operation_id=operation_id,
        )
    )

    restored = restore_journal_request(
        operation=operation,
        request_json=raw,
    )

    assert restored.primary_instance == (
        data["evidence"]
        .observation
        .observed_primary_instance
    )

    assert operation.attempt_id == (
        data["entry"].operation.attempt_id
    )

    assert operation.lock_acquired_at == (
        data["entry"].operation.lock_acquired_at
    )

    assert operation.predecessor_operation_ids == (
        data["fencing"].operation.operation_id,
        data["entry"].operation.operation_id,
    )

    assert data["fencing_calls"]

    assert_predecessors(data)

    return successor


def test_worker_dynamic_primary(runtime_primary):
    data = runtime_primary

    fields = dict(data["fields"])

    result = cycle(data, fields)

    assert_successor(data, result)

    assert fields == data["fields"]

    assert "primary_instance" not in fields


def test_worker_matching_explicit_primary(
    runtime_primary
):
    data = runtime_primary

    primary = (
        data["evidence"]
        .observation
        .observed_primary_instance
    )

    result = cycle(
        data,
        {
            **data["fields"],
            "primary_instance": primary,
        },
    )

    assert_successor(data, result)


def test_worker_execution_disabled(
    runtime_primary,
    monkeypatch,
):
    data = runtime_primary

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "false",
    )

    before = snapshot(data)

    result = cycle(
        data,
        dispatch_provider=deny_dispatch,
    )

    assert result["reason"] == (
        "VERIFIED_STAGE_ADVANCEMENT_REQUIRED"
    )

    assert result["dispatch_authorized"] is False

    assert snapshot(data) == before

    assert data["fencing_calls"] == []

    assert_boundary(data)


def test_worker_fencing_required(
    runtime_primary,
    monkeypatch,
):
    data = runtime_primary

    def deny_fencing(self, *, request):
        raise PermissionError(
            "EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED"
        )

    monkeypatch.setattr(
        AutomaticRecoveryWorker,
        "_assert_external_service_live_interlock",
        deny_fencing,
    )

    before = snapshot(data)

    result = cycle(
        data,
        dispatch_provider=deny_dispatch,
    )

    assert result["reason"] == (
        "VERIFIED_STAGE_PERSISTENT_FENCING_REQUIRED"
    )

    assert result["dispatch_authorized"] is False

    assert snapshot(data) == before

    assert_boundary(data)


def assert_failure_boundary(data, result):
    ctx = data["context"]

    assert result["dispatch_authorized"] is False

    assert result["promotion_authorized"] is False

    assert result["lock_release_authorized"] is False

    assert ctx["journal"].list_locked_operations() == (
        data["fencing"],
        data["entry"],
    )

    assert_predecessors(data)

    # Check the actual persisted event state using
    # this fixture's durable promotion request.
    row = ctx["connection"].execute(
        """
        SELECT status
        FROM recovery_events
        WHERE event_id = ?
        """,
        (data["promotion"].event_id,),
    ).fetchone()

    assert row is not None
    assert row[0] == "HOLD"

    assert result["reason"] == (
        "POSTGRES_SUCCESSOR_REVIEW_REQUIRED"
    )

    before = snapshot(data)

    for _ in range(2):

        repeated = cycle(
            data,
            dispatch_provider=deny_dispatch,
        )

        assert repeated["reason"] == (
            "EXISTING_EXECUTION_HELD"
        )

        assert repeated["dispatch_authorized"] is False

        assert repeated["lock_release_authorized"] is False

        assert snapshot(data) == before

        assert_predecessors(data)


@pytest.mark.parametrize(
    "field,value",
    [
        ("primary_instance", "untrusted-primary"),
        ("cluster_uid", "untrusted-cluster"),
    ],
)
def test_worker_conflicting_target_hold(
    runtime_primary,
    field,
    value,
):
    data = runtime_primary

    result = cycle(
        data,
        {
            **data["fields"],
            field: value,
        },
        dispatch_provider=deny_dispatch,
    )

    assert_failure_boundary(data, result)


def test_worker_missing_promotion_evidence_hold(
    runtime_primary,
):
    data = runtime_primary

    connection = data["context"]["connection"]

    connection.execute(
        """
        DELETE FROM recovery_stage_evidence
        WHERE operation_id = ?
        """,
        (
            data["entry"].operation.operation_id,
        ),
    )

    connection.commit()

    result = cycle(
        data,
        dispatch_provider=deny_dispatch,
    )

    assert_failure_boundary(data, result)


def test_worker_existing_intent_never_redispatched(
    runtime_primary,
):
    data = runtime_primary

    first = cycle(data)

    successor = assert_successor(data, first)

    result = cycle(
        data,
        dispatch_provider=deny_dispatch,
    )

    ctx = data["context"]

    latest = ctx["journal"].get_latest(
        successor.operation.operation_id
    )

    assert latest.operation == successor.operation

    assert latest.status is JournalStatus.HOLD

    assert result["dispatch_authorized"] is False

    assert result["lock_release_authorized"] is False

    assert len(
        ctx["journal"].list_locked_operations()
    ) == 3

    assert_predecessors(data)

    before = snapshot(data)

    repeated = cycle(
        data,
        dispatch_provider=deny_dispatch,
    )

    assert repeated["reason"] == (
        "EXISTING_EXECUTION_HELD"
    )

    assert snapshot(data) == before

    assert_predecessors(data)
