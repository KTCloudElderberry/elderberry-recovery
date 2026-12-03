"""Isolated successor integration.

Synthetic fencing evidence is used exclusively in tests.
No live fencing authority or infrastructure mutation is granted.
"""

import pytest

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.services.recovery_execution_journal import (
    restore_journal_request,
)

from app.services.recovery_stage_execution import (
    STAGE_ORDER,
)

from tests.test_durable_stage_evidence_atomicity import (
    context,
    successor_factory_context,
    successor_cnpg_fields,
)


def snapshot(connection):

    assert not connection.in_transaction

    return tuple(connection.iterdump())


def event_status(connection, event_id):

    return connection.execute(
        """
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (event_id,),
    ).fetchone()[0]


def assert_integrity(connection):

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []


@pytest.fixture
def verified_context(context, monkeypatch):

    connection = context["connection"]
    lock = context["lock"]

    lock.assert_owned()

    context["verify"]()

    service, request, verified = (
        successor_factory_context(context)
    )

    assert verified.status is JournalStatus.VERIFIED
    assert verified.revision == 3

    assert verified.operation.stage is STAGE_ORDER[0]

    assert event_status(
        connection,
        request.event_id,
    ) == "VALIDATING"

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    worker._connection = connection
    worker._process_lock = lock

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

    def deny_network(*args, **kwargs):

        raise AssertionError(
            "Network access forbidden in successor test"
        )

    monkeypatch.setattr(
        "socket.socket.connect",
        deny_network,
    )

    monkeypatch.setattr(
        "socket.socket.connect_ex",
        deny_network,
    )

    monkeypatch.setattr(
        "socket.create_connection",
        deny_network,
    )

    monkeypatch.setattr(
        "socket.getaddrinfo",
        deny_network,
    )

    evidence = context["repository"].load(
        request.operation_id
    )

    assert evidence is not None

    return {
        "context": context,
        "connection": connection,
        "lock": lock,
        "worker": worker,
        "service": service,
        "request": request,
        "verified": verified,
        "evidence": evidence,
        "history": tuple(
            context["journal"].get_history(
                request.operation_id
            )
        ),
        "target_fields": successor_cnpg_fields(),
        "interlock_calls": [],
    }


def run_successor(data):

    return data["worker"].run_verified_successor_cycle(
        request=data["request"],
        stage_service=data["service"],
        target_fields=data["target_fields"],
    )


def assert_predecessor_preserved(data):

    context = data["context"]
    connection = data["connection"]
    operation = data["verified"].operation

    assert context["journal"].get_latest(
        operation.operation_id
    ) == data["verified"]

    assert tuple(
        context["journal"].get_history(
            operation.operation_id
        )
    ) == data["history"]

    assert context["repository"].load(
        operation.operation_id
    ) == data["evidence"]

    row = connection.execute(
        """
        SELECT event_id, acquired_at
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
        """
    ).fetchone()

    assert row is not None
    assert row[0] == operation.event_id

    from datetime import datetime

    assert datetime.fromisoformat(
        row[1]
    ) == operation.lock_acquired_at

    data["lock"].assert_owned()

    assert_integrity(connection)


def install_synthetic_interlock(data, monkeypatch):

    # This is a test-only trust assumption.
    # The actual application interlock is not modified.

    def synthetic_interlock(*, request):

        assert request == data["request"]

        data["lock"].assert_owned()

        assert not data["connection"].in_transaction

        assert data["context"]["journal"].get_latest(
            request.operation_id
        ) == data["verified"]

        data["interlock_calls"].append(
            request.operation_id
        )

    monkeypatch.setattr(
        data["worker"],
        "_assert_external_service_live_interlock",
        synthetic_interlock,
    )


def assert_unchanged(data, before):

    assert snapshot(
        data["connection"]
    ) == before

    assert event_status(
        data["connection"],
        data["request"].event_id,
    ) == "VALIDATING"

    assert tuple(
        data["context"]["journal"].list_locked_operations()
    ) == (data["verified"],)

    assert_predecessor_preserved(data)


def test_verified_successor_real_interlock(
    verified_context,
):

    data = verified_context

    before = snapshot(data["connection"])

    for _ in range(2):

        with pytest.raises(
            PermissionError,
            match=(
                "^EXTERNAL_SERVICE_"
                "PERSISTENT_FENCING_REQUIRED$"
            ),
        ):

            run_successor(data)

        assert_unchanged(data, before)


def test_verified_successor_atomic_commit(
    verified_context,
    monkeypatch,
):

    data = verified_context

    install_synthetic_interlock(
        data,
        monkeypatch,
    )

    def deny_separate_intent(*args, **kwargs):

        raise AssertionError(
            "Separate successor insert forbidden"
        )

    monkeypatch.setattr(
        data["service"],
        "record_intent",
        deny_separate_intent,
    )

    run_successor(data)

    assert data["interlock_calls"]

    journal = data["context"]["journal"]

    entries = tuple(
        journal.list_locked_operations()
    )

    assert len(entries) == 2

    assert entries[0] == data["verified"]

    successor = entries[1]

    predecessor = data["verified"].operation
    operation = successor.operation

    assert successor.status is (
        JournalStatus.INTENT_RECORDED
    )

    assert successor.revision == 0

    assert operation.stage is STAGE_ORDER[1]

    assert operation.operation_id != (
        predecessor.operation_id
    )

    assert operation.event_id == predecessor.event_id

    assert operation.incident_id == (
        predecessor.incident_id
    )

    assert operation.attempt_id == (
        predecessor.attempt_id
    )

    assert operation.lock_acquired_at == (
        predecessor.lock_acquired_at
    )

    assert tuple(
        operation.predecessor_operation_ids
    ) == (predecessor.operation_id,)

    assert journal.get_latest(
        operation.operation_id
    ) == successor

    stored_operation, raw = (
        journal.load_durable_request(
            operation_id=operation.operation_id,
        )
    )

    assert stored_operation == operation

    restored = restore_journal_request(
        operation=stored_operation,
        request_json=raw,
    )

    assert restored.operation_id == (
        operation.operation_id
    )

    assert restored.event_id == predecessor.event_id

    assert restored.incident_id == (
        predecessor.incident_id
    )

    assert restored.fencing_operation_id == (
        predecessor.operation_id
    )

    for key, value in data["target_fields"].items():

        assert getattr(restored, key) == value

    assert event_status(
        data["connection"],
        predecessor.event_id,
    ) == "RECOVERING"

    assert tuple(
        journal.get_history(
            operation.operation_id
        )
    ) == (successor,)

    assert_predecessor_preserved(data)

    before_duplicate = snapshot(
        data["connection"]
    )

    with pytest.raises(
        (PermissionError, RuntimeError, ValueError)
    ):

        run_successor(data)

    assert snapshot(
        data["connection"]
    ) == before_duplicate

    assert tuple(
        journal.list_locked_operations()
    ) == entries

    assert_predecessor_preserved(data)


@pytest.mark.parametrize(
    "phase",
    [
        "before_intent",
        "after_intent",
    ],
)
def test_verified_successor_atomic_rollback(
    verified_context,
    monkeypatch,
    phase,
):

    data = verified_context

    install_synthetic_interlock(
        data,
        monkeypatch,
    )

    connection = data["connection"]

    before = snapshot(connection)

    original = (
        RecoveryExecutionJournalRepository
        ._record_intent_in_transaction
    )

    reached = []

    def injected(repository, *args, **kwargs):

        assert connection.in_transaction

        assert event_status(
            connection,
            data["request"].event_id,
        ) == "RECOVERING"

        reached.append(phase)

        if phase == "after_intent":

            original(
                repository,
                *args,
                **kwargs,
            )

        raise RuntimeError(
            "Injected successor atomic failure"
        )

    monkeypatch.setattr(
        RecoveryExecutionJournalRepository,
        "_record_intent_in_transaction",
        injected,
    )

    with pytest.raises(
        RuntimeError,
        match="Injected successor atomic failure",
    ):

        run_successor(data)

    assert reached == [phase]

    assert data["interlock_calls"]

    assert_unchanged(data, before)


@pytest.mark.parametrize(
    "flag",
    [
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
    ],
)
def test_verified_successor_disabled(
    verified_context,
    monkeypatch,
    flag,
):

    data = verified_context

    monkeypatch.setenv(flag, "false")

    before = snapshot(data["connection"])

    with pytest.raises(
        PermissionError,
        match="^LIVE_RECOVERY_EXECUTION_DISABLED$",
    ):

        run_successor(data)

    assert_unchanged(data, before)
