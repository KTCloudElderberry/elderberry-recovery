from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.recovery_runtime_context import (
    restore_runtime_context,
)

from test_manual_fencing_journal import payload
from test_manual_fencing_journal_repository import context
from test_atomic_manual_fencing_record import atomic_context

from test_atomic_manual_recovery_reentry import (
    reentry_context,
    dump,
    assert_integrity,
)


def test_restore_manual_cnpg_intent(reentry_context):
    c = reentry_context
    db = c["connection"]

    manual, successor = c["resume"]()

    before = dump(db)

    restored = restore_runtime_context(
        connection=db,
        process_lock=c["lock"],
        entry=successor,
    )

    assert restored.entry == successor

    assert restored.entry.status is (
        JournalStatus.INTENT_RECORDED
    )

    assert restored.request.fencing_operation_id == (
        manual.operation.operation_id
    )

    assert restored.request.operation_id == (
        successor.operation.operation_id
    )

    assert restored.dispatch_authorized is False
    assert restored.promotion_authorized is False
    assert restored.retry_authorized is False
    assert restored.lock_release_authorized is False

    assert dump(db) == before
    assert_integrity(db)
