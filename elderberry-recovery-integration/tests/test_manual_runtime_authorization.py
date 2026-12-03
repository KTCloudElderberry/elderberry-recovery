import pytest

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.recovery_runtime_context import (
    restore_runtime_context,
)

from app.services.recovery_dispatch_context import (
    build_dispatch_authorization,
)

from app.core.recovery_execution_authorization import (
    ExecutionAuthorizationError,
)

from test_manual_fencing_journal import payload
from test_manual_fencing_journal_repository import context
from test_atomic_manual_fencing_record import atomic_context

from test_atomic_manual_recovery_reentry import (
    reentry_context,
    dump,
    assert_integrity,
)


def test_manual_dispatch_eligibility(reentry_context):
    c = reentry_context
    db = c["connection"]

    manual, successor = c["resume"]()

    before = dump(db)

    restored = restore_runtime_context(
        connection=db,
        process_lock=c["lock"],
        entry=successor,
    )

    authorization = build_dispatch_authorization(
        restored=restored,
        repository=c["journal"],
        connection=db,
        process_lock=c["lock"],
    )

    assert dump(db) == before

    dispatch = authorization.consume_dispatch_eligibility(
        request=restored.request,
    )

    assert dispatch.status is JournalStatus.DISPATCHING
    assert dispatch.revision == 1
    assert dispatch.operation == successor.operation

    assert c["journal"].list_locked_operations() == (
        manual,
        dispatch,
    )

    assert dispatch.execution_authorized is False
    assert dispatch.lock_release_allowed is False

    persisted = dump(db)

    with pytest.raises(ExecutionAuthorizationError):
        authorization.consume_dispatch_eligibility(
            request=restored.request,
        )

    assert dump(db) == persisted
    assert_integrity(db)


def test_manual_dispatch_marker_not_reusable(
    reentry_context,
):
    c = reentry_context
    db = c["connection"]

    manual, successor = c["resume"]()

    restored = restore_runtime_context(
        connection=db,
        process_lock=c["lock"],
        entry=successor,
    )

    authorization = build_dispatch_authorization(
        restored=restored,
        repository=c["journal"],
        connection=db,
        process_lock=c["lock"],
    )

    dispatch = authorization.consume_dispatch_eligibility(
        request=restored.request,
    )

    before = dump(db)

    from app.core.recovery_execution_authorization import (
        RecoveryExecutionAuthorization,
    )

    restarted = RecoveryExecutionAuthorization(
        process_lock=c["lock"],
        repository=c["journal"],
        attempt_id=dispatch.operation.attempt_id,
        lock_acquired_at=dispatch.operation.lock_acquired_at,
    )

    with pytest.raises(ExecutionAuthorizationError):
        restarted.consume_dispatch_eligibility(
            request=restored.request,
        )

    assert dump(db) == before
    assert_integrity(db)
