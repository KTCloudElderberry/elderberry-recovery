"""Offline AWS polling tests."""

from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from app.core.recovery_process_lock import RecoveryProcessLock
from app.services import aws_fencing_polling as polling


class FakeReadClients:

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def describe_update(self, *, nodegroup_name, update_id):

        self.calls.append((nodegroup_name, update_id))
        response = self.responses.pop(0)

        if isinstance(response, Exception):
            raise response

        return response


@pytest.fixture
def runtime(tmp_path, monkeypatch):

    directory = tmp_path / "process-lock"
    directory.mkdir(mode=0o700)

    lock = RecoveryProcessLock(directory=directory)
    lock.acquire()

    update_id = str(uuid4())

    record = {
        "update_id": update_id,
        "plan": {
            "nodegroup_name": "synthetic-nodegroup",
        },
    }

    monkeypatch.setattr(
        polling,
        "assess_aws_journal",
        lambda **kwargs: SimpleNamespace(
            polling_candidate=True,
            reason="POLLING_CONTEXT_CANDIDATE",
        ),
    )

    monkeypatch.setattr(
        polling.time,
        "sleep",
        lambda seconds: None,
    )

    try:
        yield lock, record, update_id
    finally:
        lock.release()


def response(update_id, status):

    return {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
        "update": {
            "id": update_id,
            "type": "ConfigUpdate",
            "status": status,
            "errors": [],
        },
    }


def run(runtime, responses, **overrides):

    lock, record, update_id = runtime
    clients = FakeReadClients(responses)

    values = {
        "record": record,
        "journal": object(),
        "read_clients": clients,
        "process_lock": lock,
        "context_guard": lambda: True,
        "timeout_seconds": 10,
        "interval_seconds": 1,
        "max_attempts": 3,
    }

    values.update(overrides)

    result = polling.poll_update(**values)

    assert result.dispatch_authorized is False
    assert result.retry_authorized is False
    assert result.promotion_authorized is False
    assert result.lock_release_authorized is False
    assert result.persistent_fence_confirmed is False

    return result, clients


@pytest.mark.parametrize(
    "statuses",
    [
        ["Successful"],
        ["InProgress", "Successful"],
        ["InProgress", "InProgress", "Successful"],
    ],
)
def test_success(runtime, statuses):

    _, _, update_id = runtime

    result, clients = run(
        runtime,
        [response(update_id, s) for s in statuses],
    )

    assert result.verification_candidate
    assert not result.reconcile_required
    assert result.attempts == len(statuses)

    assert clients.calls == [
        ("synthetic-nodegroup", update_id),
    ] * len(statuses)


@pytest.mark.parametrize(
    "status",
    ["Failed", "Cancelled", "Unknown"],
)
def test_unsuccessful(runtime, status):

    _, _, update_id = runtime

    result, clients = run(
        runtime,
        [response(update_id, status)],
    )

    assert result.reconcile_required
    assert not result.verification_candidate
    assert len(clients.calls) == 1


def test_attempt_limit(runtime):

    _, _, update_id = runtime

    result, clients = run(
        runtime,
        [response(update_id, "InProgress")] * 3,
    )

    assert result.reconcile_required
    assert result.reason == "POLLING_LIMIT_REACHED"
    assert len(clients.calls) == 3


def test_api_error(runtime):

    result, clients = run(
        runtime,
        [RuntimeError("Synthetic API failure")],
    )

    assert result.reconcile_required
    assert result.reason == "DESCRIBE_UPDATE_FAILED"
    assert len(clients.calls) == 1


def test_wrong_update_id(runtime):

    result, clients = run(
        runtime,
        [response(str(uuid4()), "Successful")],
    )

    assert result.reconcile_required
    assert not result.verification_candidate


@pytest.mark.parametrize(
    "invalid",
    [
        None,
        {},
        {"update": {}},
        {"ResponseMetadata": {"HTTPStatusCode": 403}},
    ],
)
def test_malformed_response(runtime, invalid):

    result, clients = run(runtime, [invalid])

    assert result.reconcile_required
    assert not result.verification_candidate


def test_context_changed_before_call(runtime):

    result, clients = run(
        runtime,
        [],
        context_guard=lambda: False,
    )

    assert result.reconcile_required
    assert not clients.calls


def test_context_changed_after_call(runtime):

    _, _, update_id = runtime
    values = iter([True, False])

    result, clients = run(
        runtime,
        [response(update_id, "Successful")],
        context_guard=lambda: next(values),
    )

    assert result.reconcile_required
    assert not result.verification_candidate
    assert len(clients.calls) == 1


def test_context_guard_error(runtime):

    def broken_guard():
        raise RuntimeError("Synthetic context failure")

    result, clients = run(
        runtime,
        [],
        context_guard=broken_guard,
    )

    assert result.reconcile_required
    assert not clients.calls


def test_timeout(runtime, monkeypatch):

    _, _, update_id = runtime

    clock = iter([0, 0, 0, 11])

    monkeypatch.setattr(
        polling.time,
        "monotonic",
        lambda: next(clock),
    )

    result, clients = run(
        runtime,
        [response(update_id, "Successful")],
    )

    assert result.reconcile_required
    assert result.reason == "POLLING_TIMEOUT"
    assert not result.verification_candidate


def test_invalid_journal(runtime, monkeypatch):

    monkeypatch.setattr(
        polling,
        "assess_aws_journal",
        lambda **kwargs: SimpleNamespace(
            polling_candidate=False,
            reason="DISPATCH_OUTCOME_UNKNOWN",
        ),
    )

    result, clients = run(runtime, [])

    assert result.reconcile_required
    assert not clients.calls


@pytest.mark.parametrize(
    "overrides",
    [
        {"timeout_seconds": 0},
        {"timeout_seconds": 301},
        {"timeout_seconds": float("nan")},
        {"interval_seconds": 0},
        {"interval_seconds": 31},
        {"max_attempts": 0},
        {"max_attempts": 61},
        {"max_attempts": True},
        {"context_guard": None},
        {"process_lock": None},
    ],
)
def test_invalid_configuration(runtime, overrides):

    with pytest.raises(ValueError):
        run(runtime, [], **overrides)


@pytest.mark.parametrize(
    "invalid_id",
    ["invalid", "", None, str(UUID(int=0))],
)
def test_invalid_update_id(runtime, invalid_id):

    _, record, _ = runtime
    record["update_id"] = invalid_id

    result, clients = run(runtime, [])

    assert result.reconcile_required
    assert not clients.calls


def test_released_lock(runtime):

    lock, _, _ = runtime
    lock.release()

    with pytest.raises(Exception):
        run(runtime, [])


def test_persisted_repository_polling(
    runtime,
    tmp_path,
    monkeypatch,
):
    import sqlite3

    from app.db.aws_fencing_record_repository import (
        AWSFencingRecordRepository,
    )

    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )

    lock, record, update_id = runtime

    conn = sqlite3.connect(
        tmp_path / "polling-test.sqlite3"
    )

    try:
        conn.execute("PRAGMA foreign_keys=ON")

        aws_repo = AWSFencingRecordRepository(conn)

        journal_repo = RecoveryExecutionJournalRepository(
            connection=conn
        )

        entry = object()

        monkeypatch.setattr(
            aws_repo,
            "load",
            lambda **kwargs: record,
        )

        monkeypatch.setattr(
            journal_repo,
            "get_latest",
            lambda operation_id: entry,
        )

        clients = FakeReadClients([
            response(update_id, "Successful"),
        ])

        result = polling.poll_persisted_update(
            aws_repository=aws_repo,
            journal_repository=journal_repo,
            operation_id="synthetic-operation",
            read_clients=clients,
            process_lock=lock,
            context_guard=lambda: True,
        )

        assert result.verification_candidate
        assert not result.promotion_authorized
        assert not result.lock_release_authorized

    finally:
        conn.close()
