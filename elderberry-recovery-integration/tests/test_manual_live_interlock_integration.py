from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from test_atomic_manual_recovery_reentry import (
    reentry_context,
)
from test_atomic_manual_fencing_record import (
    atomic_context,
)
from test_manual_fencing_journal_repository import (
    context,
)
from test_manual_fencing_journal import (
    payload,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)
from app.services.recovery_execution_journal import (
    restore_journal_request,
)
from app.services.persistent_fencing_interlock import (
    require_persistent_fencing,
)
from app.services import manual_fencing_live_validation


REASON = "LIVE_FENCING_INTERLOCK_REQUIRED"


@pytest.fixture
def live_context(reentry_context, monkeypatch):
    c = reentry_context

    c["resume"]()

    connection = c["connection"]
    lock = c["lock"]

    journal = RecoveryExecutionJournalRepository(
        connection=connection,
    )

    entries = journal.list_locked_operations()

    assert len(entries) == 2
    assert entries[0].status.value == "MANUAL_ATTESTED"
    assert entries[1].status.value == "INTENT_RECORDED"

    operation = entries[1].operation

    stored_operation, request_json = (
        journal.load_durable_request(
            operation_id=operation.operation_id,
        )
    )

    assert stored_operation == operation
    assert type(request_json) is str

    request = restore_journal_request(
        operation=stored_operation,
        request_json=request_json,
    )

    observer = Mock(return_value=(
        "UNKNOWN",
        "AWS_MANAGED_FENCING_CHECKS_COMPLETE; test",
    ))

    monkeypatch.setattr(
        manual_fencing_live_validation,
        "observe_manual_fencing",
        observer,
    )

    runtime = SimpleNamespace(
        _connection=connection,
        _process_lock=lock,
    )

    return {
        "connection": connection,
        "journal": journal,
        "entries": entries,
        "request": request,
        "runtime": runtime,
        "observer": observer,
    }


def invoke(c, request=None):
    return require_persistent_fencing(
        reason=REASON,
        request=(
            c["request"]
            if request is None
            else request
        ),
        runtime=c["runtime"],
    )


def test_live_manual_interlock_accepted(live_context):
    c = live_context

    invoke(c)

    c["observer"].assert_called_once()

    assert c["journal"].list_locked_operations() == (
        c["entries"]
    )

    assert not c["connection"].in_transaction


@pytest.mark.parametrize("status,reason", [
    ("FAIL", "AWS primary active"),
    ("UNKNOWN", "AWS unavailable"),
    ("PASS", "Unexpected authority"),
])
def test_aws_unconfirmed_blocks(
    live_context, status, reason
):
    c = live_context

    c["observer"].return_value = (
        status,
        reason,
    )

    with pytest.raises(PermissionError, match=REASON):
        invoke(c)

    c["observer"].assert_called_once()

    assert c["journal"].list_locked_operations() == (
        c["entries"]
    )


@pytest.mark.parametrize("field", [
    "event_id",
    "incident_id",
    "operation_id",
    "fencing_operation_id",
])
def test_request_mismatch_blocks(live_context, field):
    c = live_context

    from uuid import uuid4

    invalid = c["request"].model_copy(
        update={field: str(uuid4())}
    )

    with pytest.raises(PermissionError, match=REASON):
        invoke(c, request=invalid)

    c["observer"].assert_not_called()


@pytest.mark.parametrize("flag", [
    "ELDERBERRY_AUTO_RECOVERY_ENABLED",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED",
])
def test_disabled_execution_blocks(
    live_context, monkeypatch, flag
):
    c = live_context

    monkeypatch.setenv(flag, "false")

    with pytest.raises(PermissionError, match=REASON):
        invoke(c)

    c["observer"].assert_not_called()


def test_active_sqlite_transaction_blocks(live_context):
    c = live_context
    db = c["connection"]

    db.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            PermissionError, match=REASON
        ):
            invoke(c)

        assert db.in_transaction

        c["observer"].assert_not_called()

    finally:
        db.rollback()


def test_aws_exception_blocks(live_context):
    c = live_context

    c["observer"].side_effect = RuntimeError(
        "Synthetic AWS API failure"
    )

    with pytest.raises(PermissionError, match=REASON):
        invoke(c)

    c["observer"].assert_called_once()


def test_cross_policy_interlock_blocks(
    live_context, monkeypatch
):
    c = live_context

    monkeypatch.setenv(
        "ELDERBERRY_MANUAL_FENCING_MODE",
        "CNPG_DATABASE",
    )

    with pytest.raises(PermissionError, match=REASON):
        invoke(c)

    c["observer"].assert_not_called()

    assert c["journal"].list_locked_operations() == (
        c["entries"]
    )
