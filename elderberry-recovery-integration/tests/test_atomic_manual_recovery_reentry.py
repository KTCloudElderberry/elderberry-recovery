from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    RecoveryExecutionStage,
)

from app.db.recovery_orchestration_repository import (
    RecoveryOrchestrationRepository,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.db.recovery_stage_evidence_repository import (
    RecoveryStageEvidenceRepository,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
    restore_journal_request,
)

from test_manual_fencing_journal import payload

from test_manual_fencing_journal_repository import context

from test_atomic_manual_fencing_record import atomic_context

from test_durable_stage_evidence_atomicity import (
    successor_cnpg_fields,
)


@pytest.fixture
def reentry_context(
    atomic_context,
    tmp_path,
    monkeypatch,
):
    c = atomic_context
    db = c["connection"]

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    lock_dir = tmp_path / "manual-recovery-lock"
    lock_dir.mkdir(mode=0o700)

    lock = RecoveryProcessLock(lock_dir)

    # Extend the isolated minimal event schema for
    # orchestration state and reason persistence.
    columns = {
        row[1]
        for row in db.execute(
            "PRAGMA table_info(recovery_events)"
        ).fetchall()
    }

    assert "reason" not in columns

    db.execute("""
        ALTER TABLE recovery_events
        ADD COLUMN reason TEXT NOT NULL
        DEFAULT 'Synthetic HOLD event'
    """)

    assert "reason" in {
        row[1]
        for row in db.execute(
            "PRAGMA table_info(recovery_events)"
        ).fetchall()
    }

    # Use isolated database tables for audit and alert
    # persistence. No operational database is opened.
    db.execute("""
        CREATE TABLE recovery_audit_logs (
            id INTEGER PRIMARY KEY,
            event_id TEXT NOT NULL,
            from_status TEXT NOT NULL,
            to_status TEXT NOT NULL,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
    """)

    db.execute("""
        CREATE TABLE test_recovery_alerts (
            id INTEGER PRIMARY KEY,
            event_id TEXT NOT NULL,
            status TEXT NOT NULL,
            reason TEXT NOT NULL
        )
    """)

    def record_alert(
        connection,
        event_id,
        status,
        reason,
    ):
        assert connection is db
        assert connection.in_transaction

        connection.execute("""
            INSERT INTO test_recovery_alerts
                (event_id, status, reason)
            VALUES (?, ?, ?)
        """, (
            event_id,
            status.value,
            reason,
        ))

    monkeypatch.setattr(
        "app.db.recovery_orchestration_repository."
        "insert_recovery_alert",
        record_alert,
    )

    db.commit()

    from app.services.recovery_execution_journal import (
        CNPGPromotionRequest,
    )

    first = c["intent"].operation

    request = CNPGPromotionRequest(
        event_id=first.event_id,
        incident_id=first.incident_id,
        operation_id=str(uuid4()),
        fencing_operation_id=first.operation_id,
        requested_at=datetime.now(timezone.utc),
        **successor_cnpg_fields(),
    )

    successor = build_journal_operation(
        request=request,
        attempt_id=first.attempt_id,
        lock_acquired_at=first.lock_acquired_at,
    )

    intent = JournalEntry(
        operation=successor,
        status=JournalStatus.INTENT_RECORDED,
        revision=0,
        recorded_at=datetime.now(timezone.utc),
        reason="Synthetic CNPG successor template",
    )

    with lock:
        repository = RecoveryOrchestrationRepository(
            connection=db,
            process_lock=lock,
        )

        values = {
            "fencing_intent": c["intent"],
            "fencing_request_json":
                c["request"].model_dump_json(),
            "manual_evidence": c["evidence"],
            "successor_intent": intent,
            "successor_request_json":
                request.model_dump_json(),
            "recovery_site_ready": True,
            "replication_ready": True,
            "standby_ready": True,
            "safety_observed_at":
                datetime.now(timezone.utc),
        }

        def resume(**overrides):
            arguments = dict(values)
            arguments.update(overrides)

            return repository.resume_manual_fencing_owned(
                **arguments
            )

        yield {
            **c,
            "lock": lock,
            "orchestration": repository,
            "successor": successor,
            "resume": resume,
            "values": values,
        }


def dump(db):
    return tuple(db.iterdump())


def assert_integrity(db):
    assert not db.in_transaction

    assert db.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert not db.execute(
        "PRAGMA foreign_key_check"
    ).fetchall()


def test_manual_reentry_commit(reentry_context):
    c = reentry_context
    db = c["connection"]

    locks_before = db.execute("""
        SELECT * FROM recovery_execution_locks
    """).fetchall()

    manual, successor = c["resume"]()

    assert_integrity(db)

    assert manual.status is JournalStatus.MANUAL_ATTESTED
    assert manual.revision == 1

    assert successor.status is JournalStatus.INTENT_RECORDED
    assert successor.revision == 0

    assert successor.operation.stage is (
        RecoveryExecutionStage.CNPG_PROMOTION
    )

    assert successor.operation.requested_at >= (
        manual.recorded_at
    )

    assert successor.operation.predecessor_operation_ids == (
        manual.operation.operation_id,
    )

    assert not successor.execution_authorized
    assert not successor.next_stage_authorized
    assert not successor.lock_release_allowed

    assert db.execute("""
        SELECT status FROM recovery_events
    """).fetchone()[0] == "RECOVERING"

    assert db.execute("""
        SELECT * FROM recovery_execution_locks
    """).fetchall() == locks_before

    assert db.execute("""
        SELECT from_status, to_status
        FROM recovery_audit_logs
    """).fetchall() == [
        ("HOLD", "RECOVERING")
    ]

    assert db.execute("""
        SELECT status FROM test_recovery_alerts
    """).fetchall() == [
        ("RECOVERING",)
    ]

    journal = c["journal"]

    assert journal.get_history(
        manual.operation.operation_id
    ) == (c["intent"], manual)

    assert journal.get_history(
        successor.operation.operation_id
    ) == (successor,)

    operation, raw = journal.load_durable_request(
        operation_id=successor.operation.operation_id,
    )

    request = restore_journal_request(
        operation=operation,
        request_json=raw,
    )

    assert request.requested_at == (
        successor.operation.requested_at
    )

    assert request.fencing_operation_id == (
        manual.operation.operation_id
    )

    assert c["repository"].load(
        manual.operation.operation_id
    ) == c["evidence"]

    c["lock"].assert_owned()


@pytest.mark.parametrize("flag", [
    "ELDERBERRY_AUTO_RECOVERY_ENABLED",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED",
])
def test_disabled_execution_rejected(
    reentry_context,
    monkeypatch,
    flag,
):
    c = reentry_context
    db = c["connection"]

    before = dump(db)

    monkeypatch.setenv(flag, "false")

    with pytest.raises(
        PermissionError,
        match="AUTOMATIC_EXECUTION_DISABLED",
    ):
        c["resume"]()

    assert dump(db) == before
    assert_integrity(db)


@pytest.mark.parametrize("field", [
    "recovery_site_ready",
    "replication_ready",
    "standby_ready",
])
def test_unready_rejected(
    reentry_context,
    field,
):
    c = reentry_context
    db = c["connection"]

    before = dump(db)

    with pytest.raises(
        PermissionError,
        match="RECOVERY_READINESS_UNSATISFIED",
    ):
        c["resume"](**{field: False})

    assert dump(db) == before
    assert_integrity(db)


@pytest.mark.parametrize("offset", [-31, 60])
def test_invalid_readiness_timestamp(
    reentry_context,
    offset,
):
    c = reentry_context
    db = c["connection"]

    before = dump(db)

    observed_at = (
        datetime.now(timezone.utc)
        + timedelta(seconds=offset)
    )

    with pytest.raises(
        PermissionError,
        match="RECOVERY_READINESS_STALE",
    ):
        c["resume"](
            safety_observed_at=observed_at
        )

    assert dump(db) == before
    assert_integrity(db)


def test_missing_attestation_rejected(
    reentry_context,
):
    c = reentry_context
    db = c["connection"]

    db.execute("""
        DELETE FROM
        administrator_persistent_fencing_attestations
    """)

    db.commit()

    before = dump(db)

    with pytest.raises(
        PermissionError,
        match="DURABLE_ADMINISTRATOR_ATTESTATION_REQUIRED",
    ):
        c["resume"]()

    assert dump(db) == before
    assert_integrity(db)


@pytest.mark.parametrize("phase", [
    "before_successor",
    "after_successor",
    "durable_chain",
    "after_alert",
])
def test_full_transaction_rollback(
    reentry_context,
    monkeypatch,
    phase,
):
    c = reentry_context
    db = c["connection"]

    before = dump(db)

    reached = []

    if phase in {
        "before_successor",
        "after_successor",
    }:
        original = (
            RecoveryExecutionJournalRepository
            ._record_intent_in_transaction
        )

        def injected(self, entry, **kwargs):
            if entry.operation.stage is not (
                RecoveryExecutionStage.CNPG_PROMOTION
            ):
                return original(
                    self,
                    entry,
                    **kwargs,
                )

            reached.append(phase)

            assert db.in_transaction

            assert db.execute("""
                SELECT status FROM recovery_events
            """).fetchone()[0] == "RECOVERING"

            if phase == "after_successor":
                original(
                    self,
                    entry,
                    **kwargs,
                )

            raise RuntimeError(
                "Injected transaction failure"
            )

        monkeypatch.setattr(
            RecoveryExecutionJournalRepository,
            "_record_intent_in_transaction",
            injected,
        )

    elif phase == "durable_chain":
        original = (
            RecoveryStageEvidenceRepository
            ._assert_durable_chain_in_transaction
        )

        def injected(self, *args, **kwargs):
            original(self, *args, **kwargs)

            reached.append(phase)

            raise RuntimeError(
                "Injected transaction failure"
            )

        monkeypatch.setattr(
            RecoveryStageEvidenceRepository,
            "_assert_durable_chain_in_transaction",
            injected,
        )

    else:
        import app.db.recovery_orchestration_repository as module

        original = module.insert_recovery_alert

        def injected(*args, **kwargs):
            original(*args, **kwargs)

            reached.append(phase)

            raise RuntimeError(
                "Injected transaction failure"
            )

        monkeypatch.setattr(
            module,
            "insert_recovery_alert",
            injected,
        )

    with pytest.raises(
        RuntimeError,
        match="Injected transaction failure",
    ):
        c["resume"]()

    assert reached == [phase]

    assert dump(db) == before

    assert db.execute("""
        SELECT status FROM recovery_events
    """).fetchone()[0] == "HOLD"

    assert_integrity(db)

    c["lock"].assert_owned()
