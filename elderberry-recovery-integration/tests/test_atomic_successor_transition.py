from contextlib import closing
from datetime import datetime, timezone
from unittest.mock import patch
from uuid import uuid4
import json
import sqlite3

import pytest

from test_durable_stage_evidence_atomicity import (
    context,
    successor_factory_context,
    successor_cnpg_fields,
)

from app.models.recovery import RecoveryStatus

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)

from app.models.primary_fencing import FencingRequest

from app.db.recovery_orchestration_repository import (
    RecoveryOrchestrationRepository,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
    restore_journal_request,
)

from app.services.recovery_request_factory import (
    build_successor_request,
)


def dump(connection):
    return "\n".join(connection.iterdump())


def prepare(context):

    verified = context["verify"]()

    service, request, entry = (
        successor_factory_context(context)
    )

    assert verified == entry
    assert entry.status is JournalStatus.VERIFIED

    successor = build_successor_request(
        stage_service=service,
        current_request=request,
        target_fields=successor_cnpg_fields(),
    )

    operation = service._operation(successor)

    intent = JournalEntry(
        operation=operation,
        status=JournalStatus.INTENT_RECORDED,
        revision=0,
        recorded_at=datetime.now(timezone.utc),
        reason="Synthetic successor intent",
    )

    repository = RecoveryOrchestrationRepository(
        connection=context["connection"],
        process_lock=context["lock"],
    )

    values = {
        "event_id": operation.event_id,
        "incident_id": operation.incident_id,
        "attempt_id": operation.attempt_id,
        "lock_acquired_at": operation.lock_acquired_at,
        "expected_status": RecoveryStatus.VALIDATING,
        "new_status": RecoveryStatus.RECOVERING,
        "reason": "Synthetic atomic transition",
        "successor_entry": intent,
        "successor_request_json": successor.model_dump_json(),
    }

    return repository, values, successor, verified


def assert_integrity(connection):

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert not connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall()


def assert_unchanged(context, before, verified):

    connection = context["connection"]

    assert_integrity(connection)

    assert dump(connection) == before

    assert context["journal"].get_latest(
        context["operation_id"]
    ) == verified

    context["lock"].assert_owned()

    with closing(
        sqlite3.connect(context["path"])
    ) as reader:
        assert dump(reader) == before


def test_atomic_successor_commit(context):

    repository, values, successor, verified = (
        prepare(context)
    )

    connection = context["connection"]

    locks_before = [
        tuple(row)
        for row in connection.execute(
            "SELECT * FROM recovery_execution_locks"
        ).fetchall()
    ]

    audit_before = connection.execute(
        "SELECT COUNT(*) FROM recovery_audit_logs"
    ).fetchone()[0]

    updated = repository.transition_owned(**values)

    assert updated.status is RecoveryStatus.RECOVERING

    assert_integrity(connection)

    context["lock"].assert_owned()

    with closing(
        sqlite3.connect(context["path"])
    ) as reader:

        reader.execute("PRAGMA foreign_keys=ON")

        assert reader.execute(
            """
            SELECT status FROM recovery_events
            WHERE event_id = ?
            """,
            (successor.event_id,),
        ).fetchone()[0] == "RECOVERING"

        journal = RecoveryExecutionJournalRepository(
            connection=reader,
        )

        saved = journal.get_latest(
            successor.operation_id
        )

        assert saved == values["successor_entry"]

        operation, raw = journal.load_durable_request(
            operation_id=successor.operation_id,
        )

        assert restore_journal_request(
            operation=operation,
            request_json=raw,
        ) == successor

        assert journal.get_latest(
            verified.operation.operation_id
        ) == verified

        assert reader.execute(
            "SELECT * FROM recovery_execution_locks"
        ).fetchall() == locks_before

        assert reader.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs"
        ).fetchone()[0] == audit_before + 1

        assert_integrity(reader)

        assert not saved.execution_authorized
        assert not saved.next_stage_authorized
        assert not saved.lock_release_allowed


@pytest.mark.parametrize(
    "phase",
    ["before", "after", "lock_loss"],
)
def test_atomic_successor_rollback(context, phase):

    repository, values, successor, verified = (
        prepare(context)
    )

    connection = context["connection"]
    lock = context["lock"]

    before = dump(connection)

    journal = repository._journal

    original = journal._record_intent_in_transaction

    reached = []

    def injected(*args, **kwargs):

        assert connection.in_transaction

        status = connection.execute(
            """
            SELECT status FROM recovery_events
            WHERE event_id = ?
            """,
            (successor.event_id,),
        ).fetchone()[0]

        assert status == "RECOVERING"

        reached.append(phase)

        if phase == "before":
            raise RuntimeError("Injected before intent")

        result = original(*args, **kwargs)

        assert connection.execute(
            """
            SELECT COUNT(*)
            FROM recovery_execution_requests
            WHERE operation_id = ?
            """,
            (successor.operation_id,),
        ).fetchone()[0] == 1

        if phase == "lock_loss":
            lock.release()
            return result

        raise RuntimeError("Injected after intent")

    try:
        with patch.object(
            journal,
            "_record_intent_in_transaction",
            side_effect=injected,
        ):
            with pytest.raises(
                Exception,
                match=(
                    "Current process does not own the lock"
                    if phase == "lock_loss"
                    else "Injected"
                ),
            ):
                repository.transition_owned(**values)

    finally:
        if phase == "lock_loss" and reached:
            lock.acquire()

    assert reached == [phase]

    assert_unchanged(context, before, verified)


def test_atomic_successor_sqlite_insert_failure(context):

    repository, values, successor, verified = (
        prepare(context)
    )

    connection = context["connection"]

    connection.execute("""
        CREATE TRIGGER injected_successor_failure
        BEFORE INSERT ON recovery_execution_journal
        WHEN NEW.revision = 0
        BEGIN
            SELECT RAISE(
                ABORT,
                'Injected successor journal failure'
            );
        END
    """)

    connection.commit()

    before = dump(connection)

    with pytest.raises(
        sqlite3.IntegrityError,
        match="Injected successor journal failure",
    ):
        repository.transition_owned(**values)

    assert_unchanged(context, before, verified)


@pytest.mark.parametrize(
    "case",
    [
        "missing_entry",
        "missing_request",
        "invalid_type",
        "wrong_attempt",
        "wrong_predecessor",
        "wrong_stage",
        "tampered_request",
    ],
)
def test_atomic_successor_rejection(context, case):

    repository, values, successor, verified = (
        prepare(context)
    )

    connection = context["connection"]

    before = dump(connection)

    if case == "missing_entry":
        values["successor_entry"] = None

    elif case == "missing_request":
        values["successor_request_json"] = None

    elif case == "invalid_type":
        values["successor_entry"] = object()

    elif case == "tampered_request":

        payload = json.loads(
            values["successor_request_json"]
        )

        payload["cluster_uid"] = str(uuid4())

        values["successor_request_json"] = (
            json.dumps(payload)
        )

    else:

        request = successor
        attempt_id = values["attempt_id"]

        if case == "wrong_attempt":
            attempt_id = str(uuid4())

        elif case == "wrong_predecessor":
            request = successor.model_copy(
                update={
                    "fencing_operation_id": str(uuid4())
                }
            )

        elif case == "wrong_stage":
            request = FencingRequest(
                event_id=successor.event_id,
                incident_id=successor.incident_id,
                operation_id=str(uuid4()),
                target_id="synthetic-invalid-successor",
                requested_at=datetime.now(timezone.utc),
            )

        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=values["lock_acquired_at"],
        )

        values["successor_entry"] = JournalEntry(
            operation=operation,
            status=JournalStatus.INTENT_RECORDED,
            revision=0,
            recorded_at=datetime.now(timezone.utc),
            reason="Synthetic invalid successor",
        )

        values["successor_request_json"] = (
            request.model_dump_json()
        )

    expected = {
        "missing_entry": "Incomplete successor intent",
        "missing_request": "Incomplete successor intent",
        "invalid_type": "Invalid successor journal entry",
        "wrong_attempt": "Successor context mismatch",
        "wrong_predecessor": "Successor stage or predecessor mismatch",
        "wrong_stage": "Successor stage or predecessor mismatch",
        "tampered_request": "Stored request identity mismatch",
    }

    with pytest.raises(
        Exception,
        match=expected[case],
    ):
        repository.transition_owned(**values)

    assert_unchanged(context, before, verified)


@pytest.mark.parametrize(
    "expected_status,new_status",
    [
        (
            RecoveryStatus.VALIDATING,
            RecoveryStatus.RECOVERING,
        ),
        (
            RecoveryStatus.RECOVERING,
            RecoveryStatus.VERIFYING,
        ),
    ],
)
def test_non_atomic_forward_transition_rejected(
    context,
    expected_status,
    new_status,
):

    repository, values, successor, verified = (
        prepare(context)
    )

    connection = context["connection"]

    before = dump(connection)

    values.pop("successor_entry")
    values.pop("successor_request_json")

    values["expected_status"] = expected_status
    values["new_status"] = new_status

    with pytest.raises(
        ValueError,
        match="Atomic successor intent required",
    ):
        repository.transition_owned(**values)

    assert_unchanged(
        context, before, verified
    )


def test_hold_without_successor_preserved(context):

    repository, values, successor, verified = (
        prepare(context)
    )

    connection = context["connection"]

    values.pop("successor_entry")
    values.pop("successor_request_json")

    values["new_status"] = RecoveryStatus.HOLD

    before_locks = [
        tuple(row)
        for row in connection.execute(
            "SELECT * FROM recovery_execution_locks"
        ).fetchall()
    ]

    result = repository.transition_owned(**values)

    assert result.status is RecoveryStatus.HOLD

    assert context["journal"].get_latest(
        context["operation_id"]
    ) == verified

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM recovery_execution_operations
        WHERE operation_id = ?
        """,
        (successor.operation_id,),
    ).fetchone()[0] == 0

    assert [
        tuple(row)
        for row in connection.execute(
            "SELECT * FROM recovery_execution_locks"
        ).fetchall()
    ] == before_locks

    assert_integrity(connection)

    context["lock"].assert_owned()
