"""Construct execution authorization from a durable runtime context."""

from app.core.recovery_execution_authorization import (
    RecoveryExecutionAuthorization,
)
from app.services.recovery_runtime_context import (
    RestoredRuntimeContext,
)
from app.models.recovery_execution_journal import (
    JournalStatus,
)


def build_dispatch_authorization(
    *,
    restored,
    repository,
    connection,
    process_lock,
):
    if type(restored) is not RestoredRuntimeContext:
        raise TypeError("Invalid restored runtime context")

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    entry = restored.entry
    operation = entry.operation
    service = restored.stage_service

    if (
        entry.status is not JournalStatus.INTENT_RECORDED
        or entry.revision != 0
    ):
        raise PermissionError("New intent required")

    if (
        service._connection is not connection
        or service._process_lock is not process_lock
    ):
        raise PermissionError("Stage context mismatch")

    if repository.get_latest(operation.operation_id) != entry:
        raise PermissionError("Durable intent changed")

    if service._operation(restored.request) != operation:
        raise PermissionError("Request context mismatch")

    history = service._history(
        operation,
        include_current=True,
    )

    if not history or history[-1] != entry:
        raise PermissionError("Durable history changed")

    service._assert_active(operation, history)

    if service._repository.get_latest(
        operation.operation_id
    ) != entry:
        raise PermissionError(
            "Stage repository intent mismatch"
        )

    authorization = RecoveryExecutionAuthorization(
        process_lock=process_lock,
        repository=service._repository,
        attempt_id=operation.attempt_id,
        lock_acquired_at=operation.lock_acquired_at,
    )

    if authorization._repository is not service._repository:
        raise PermissionError(
            "Mutation authorization repository mismatch"
        )

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Unexpected transaction")

    if repository.get_latest(operation.operation_id) != entry:
        raise PermissionError("Durable intent changed")

    return authorization


def dispatch_new_successor(
    *,
    worker,
    successor,
    repository,
    connection,
    process_lock,
    safety_service,
    probe=None,
):
    """Dispatch a successor created in the current execution flow.

    The caller must supply a newly committed successor, not an
    intent discovered during restart reconciliation.
    """
    import os

    from app.services.recovery_runtime_context import (
        restore_runtime_context,
    )

    if (
        os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true"
        or os.environ.get(
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) != "true"
    ):
        raise PermissionError(
            "LIVE_RECOVERY_EXECUTION_DISABLED"
        )

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if (
        successor.status is not JournalStatus.INTENT_RECORDED
        or successor.revision != 0
        or not successor.operation.predecessor_operation_ids
    ):
        raise PermissionError("New successor required")

    restored = restore_runtime_context(
        connection=connection,
        process_lock=process_lock,
        entry=successor,
    )

    worker._assert_external_service_live_interlock(
        request=restored.request,
    )

    authorization = build_dispatch_authorization(
        restored=restored,
        repository=repository,
        connection=connection,
        process_lock=process_lock,
    )

    process_lock.assert_owned()

    if repository.get_latest(
        successor.operation.operation_id
    ) != successor:
        raise PermissionError("Successor changed")

    result = worker.run_live_stage_cycle(
        request=restored.request,
        stage_service=restored.stage_service,
        safety_service=safety_service,
        authorization=authorization,
        probe=probe,
    )

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Unfinished dispatch transaction")

    if (
        result["operation_id"]
            != successor.operation.operation_id
        or result["stage"]
            != successor.operation.stage.value
        or result["automatic_retry_authorized"] is not False
    ):
        raise RuntimeError("Unexpected dispatch result")

    return result


def verify_dispatched_successor(
    *,
    worker,
    successor,
    repository,
    connection,
    process_lock,
    verifier,
    execution=None,
    expected_system_identifier=None,
):
    """Verify a submitted successor without resubmitting it."""
    import os

    from app.models.recovery_execution_journal import (
        STAGE_ORDER,
    )
    from app.services.recovery_runtime_context import (
        restore_runtime_context,
    )

    if (
        os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true"
        or os.environ.get(
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) != "true"
    ):
        raise PermissionError(
            "LIVE_RECOVERY_EXECUTION_DISABLED"
        )

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    operation = successor.operation

    if (
        successor.status is not JournalStatus.INTENT_RECORDED
        or successor.revision != 0
        or operation.stage not in STAGE_ORDER[1:4]
    ):
        raise PermissionError(
            "Unsupported successor verification context"
        )

    if verifier is None:
        raise PermissionError(
            "Independent verifier required"
        )

    latest = repository.get_latest(
        operation.operation_id
    )

    if (
        latest is None
        or latest.operation != operation
        or latest.status is not JournalStatus.RESULT_RECORDED
        or latest.revision != 2
    ):
        raise PermissionError(
            "Durable submission result required"
        )

    restored = restore_runtime_context(
        connection=connection,
        process_lock=process_lock,
        entry=latest,
    )

    worker._assert_external_service_live_interlock(
        request=restored.request,
    )

    result = worker.run_live_stage_cycle(
        request=restored.request,
        stage_service=restored.stage_service,
        verifier=verifier,
        execution=execution,
        expected_system_identifier=(
            expected_system_identifier
        ),
    )

    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError(
            "Unfinished verification transaction"
        )

    if (
        result["operation_id"] != operation.operation_id
        or result["stage"] != operation.stage.value
        or result["processed_action"]
            != "INDEPENDENT_VERIFICATION_REQUIRED"
        or result["automatic_retry_authorized"] is not False
    ):
        raise RuntimeError(
            "Unexpected verification result"
        )

    verified = repository.get_latest(
        operation.operation_id
    )

    if (
        verified is None
        or verified.operation != operation
        or verified.status is not JournalStatus.VERIFIED
        or verified.revision != 3
    ):
        raise RuntimeError(
            "Independent verification not durable"
        )

    return result
