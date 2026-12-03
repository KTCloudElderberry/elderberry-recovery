import pytest

from test_cloudflare_durable_journal_integration import (
    context,
    scenario,
    durable_dns,
    persist_result,
    snapshot,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from tools.run_recovery_worker import (
    run_runtime_cycle,
)


@pytest.fixture
def runtime_dns(durable_dns, monkeypatch):

    data = durable_dns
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

    data["worker"] = worker

    return data


def deny_dispatch(**kwargs):
    pytest.fail(
        "Existing DNS operation must not be dispatched again"
    )


def cycle(data):

    return run_runtime_cycle(
        data["worker"],
        dispatch_provider=deny_dispatch,
    )


def event_status(data):

    return data["context"]["connection"].execute(
        """
        SELECT status
        FROM recovery_events
        WHERE event_id = ?
        """,
        (data["request"].event_id,),
    ).fetchone()[0]


def assert_hold_boundary(data):

    ctx = data["context"]
    request = data["request"]
    connection = ctx["connection"]
    journal = ctx["journal"]

    assert event_status(data) == "HOLD"

    latest = journal.get_latest(
        request.operation_id
    )

    assert latest.status is JournalStatus.HOLD

    assert not latest.execution_authorized
    assert not latest.next_stage_authorized
    assert not latest.lock_release_allowed

    operations = journal.list_locked_operations()

    assert len(operations) == 4

    assert operations[-1] == latest

    for predecessor in data["predecessors"]:

        operation_id = (
            predecessor.operation.operation_id
        )

        assert journal.get_latest(
            operation_id
        ) == predecessor

        assert ctx["repository"].load(
            operation_id
        ) is not None

    assert connection.execute(
        """
        SELECT event_id
        FROM recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
        """
    ).fetchone()[0] == request.event_id

    ctx["lock"].assert_owned()

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert not connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall()


@pytest.mark.parametrize(
    "mode",
    [
        "confirmed",
        "missing",
        "started",
        "wrong_operation",
        "unconfirmed_update",
        "wrong_reference",
    ],
)
def test_existing_dns_result_requires_safe_hold(
    runtime_dns,
    mode,
):

    data = runtime_dns

    submitted = persist_result(data, mode)

    assert submitted.status is (
        JournalStatus.RESULT_RECORDED
    )

    assert event_status(data) == "RECOVERING"

    store = data["store"]

    receipt_before = store.read(
        operation_id=data["request"].operation_id
    )

    cycle(data)

    assert_hold_boundary(data)

    assert store.read(
        operation_id=data["request"].operation_id
    ) == receipt_before


def test_interrupted_dns_dispatch_requires_hold(
    runtime_dns,
):

    data = runtime_dns

    data["store"].record_started(
        request=data["request"]
    )

    receipt_before = data["store"].read(
        operation_id=data["request"].operation_id
    )

    assert data["context"]["journal"].get_latest(
        data["request"].operation_id
    ).status is JournalStatus.DISPATCHING

    cycle(data)

    assert_hold_boundary(data)

    assert data["store"].read(
        operation_id=data["request"].operation_id
    ) == receipt_before


def test_hold_does_not_retry_on_next_cycle(
    runtime_dns,
):

    data = runtime_dns

    persist_result(data, "confirmed")

    cycle(data)

    assert_hold_boundary(data)

    before = snapshot(data)

    cycle(data)
    cycle(data)

    assert_hold_boundary(data)

    assert snapshot(data) == before
