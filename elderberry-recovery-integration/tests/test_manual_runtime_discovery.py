import pytest

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from test_manual_fencing_journal import payload
from test_manual_fencing_journal_repository import context
from test_atomic_manual_fencing_record import atomic_context

from test_atomic_manual_recovery_reentry import (
    reentry_context,
    dump,
    assert_integrity,
)


def test_discover_manual_successor(reentry_context):
    c = reentry_context
    db = c["connection"]

    manual, successor = c["resume"]()

    before = dump(db)

    entries = c["journal"].list_locked_operations()

    assert entries == (manual, successor)

    assert entries[0].status is (
        JournalStatus.MANUAL_ATTESTED
    )

    assert entries[1].status is (
        JournalStatus.INTENT_RECORDED
    )

    assert dump(db) == before
    assert_integrity(db)


def test_discovery_does_not_authorize_execution(
    reentry_context,
):
    c = reentry_context

    c["resume"]()

    entries = c["journal"].list_locked_operations()

    for entry in entries:
        assert not entry.execution_authorized
        assert not entry.next_stage_authorized
        assert not entry.lock_release_allowed
