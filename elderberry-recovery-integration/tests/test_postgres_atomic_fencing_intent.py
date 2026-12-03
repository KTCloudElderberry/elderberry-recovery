import sqlite3
from pathlib import Path
from datetime import datetime, timedelta, timezone
from dataclasses import replace
from uuid import uuid4

import pytest

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.db import database

from app.db.recovery_request_store import (
    install_request_store,
)

from app.db.database import (
    init_worker_runtime_schema,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.models.postgres_trust_evidence import (
    PostgresTrustEvidence,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.postgres_atomic_fencing_intent import (
    AtomicFencingIntentService,
    AtomicFencingIntentError,
    FencingRequest,
)

from app.services.recovery_execution_journal import (
    restore_journal_request,
)

from app.services.postgres_prefencing_context import (
    PreFencingContextValidator,
)


@pytest.fixture
def atomic_context(tmp_path, monkeypatch):
    lock_dir = tmp_path / "lock"
    lock_dir.mkdir(mode=0o700)
    lock_dir.chmod(0o700)

    lock = RecoveryProcessLock(lock_dir)
    lock.acquire()

    path = tmp_path / "recovery.sqlite3"
    connection = None

    try:
        # Match the existing application initialization
        # contract while keeping the database isolated.
        assert path.is_absolute()
        assert path.resolve().is_relative_to(
            Path("/tmp").resolve()
        )
        assert any(
            part.startswith("pytest-")
            for part in path.resolve().parts
        )
        assert path.parent.resolve() == tmp_path.resolve()
        assert not path.exists()
        assert not path.is_symlink()

        monkeypatch.setattr(
            database,
            "DB_PATH",
            path,
        )

        assert database.DB_PATH == path

        database.init_db()

        assert path.is_file()
        assert not path.is_symlink()

        connection = database.get_connection()

        main_path = next(
            row[2]
            for row in connection.execute(
                "PRAGMA database_list"
            )
            if row[1] == "main"
        )

        assert Path(main_path).resolve() == path.resolve()

        assert connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] == 1

        assert not connection.in_transaction

        init_worker_runtime_schema(
            connection=connection,
            process_lock=lock,
        )

        assert not connection.in_transaction

        trust = PostgresTrustRepository(
            connection=connection,
            process_lock=lock,
        )

        trust.install_schema()

        # Initialize the actual durable request store.
        # This initializer does not own the transaction.
        lock.assert_owned()

        assert not connection.in_transaction

        connection.execute("BEGIN IMMEDIATE")

        try:
            install_request_store(connection)

            assert connection.in_transaction

            lock.assert_owned()

            connection.commit()

        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise

        assert not connection.in_transaction

        required_storage = {
            "recovery_postgres_trust_evidence",
            "recovery_execution_operations",
            "recovery_execution_requests",
            "recovery_execution_journal",
        }

        actual_storage = {
            row[0]
            for row in connection.execute(
                """
                SELECT name
                FROM main.sqlite_master
                WHERE type = 'table'
                """
            )
        }

        assert required_storage <= actual_storage, (
            "Missing atomic persistence tables",
            required_storage - actual_storage,
        )

        for table in sorted(required_storage):
            assert connection.execute(
                f"SELECT COUNT(*) FROM main.{table}"
            ).fetchone()[0] == 0

        lock.assert_owned()

        journal = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        # Actual application schema, not replacement
        # CREATE TABLE declarations.
        required = {
            "recovery_events": {
                "event_id",
                "incident_id",
                "incident_status",
                "failure_type",
                "status",
            },
            "recovery_execution_locks": {
                "lock_name",
                "event_id",
                "acquired_at",
            },
            "diagnosis_event_history": {
                "recovery_event_id",
                "incident_id",
                "status",
            },
            "recovery_execution_operations": {
                "operation_id",
                "event_id",
            },
        }

        for table, expected in required.items():
            columns = {
                row[1]
                for row in connection.execute(
                    f"PRAGMA main.table_info({table})"
                )
            }

            assert expected <= columns, (
                table,
                expected - columns,
            )

        acquired = datetime.now(timezone.utc)
        event_id = str(uuid4())
        incident_id = str(uuid4())

        # Populate only an isolated test event.
        values = {
            "event_id": event_id,
            "incident_id": incident_id,
            "incident_status": "OPEN",
            "failure_type": "SITE_OUTAGE",
            "status": "VALIDATING",
            "created_at": acquired.isoformat(),
            "updated_at": acquired.isoformat(),
            "detected_at": acquired.isoformat(),
            "occurred_at": acquired.isoformat(),
            "severity": "CRITICAL",
            "source": "isolated-test",
            "reason": "Synthetic atomic intent test",
            "description": "Synthetic isolated event",
            "message": "Synthetic isolated event",
            "title": "Synthetic isolated event",
        }

        columns = connection.execute(
            "PRAGMA main.table_info(recovery_events)"
        ).fetchall()

        selected = {
            row[1]: values[row[1]]
            for row in columns
            if row[1] in values
        }

        # Fail rather than invent values for unknown
        # required application columns.
        missing = [
            row[1]
            for row in columns
            if row[3]
            and row[4] is None
            and row[1] not in selected
            and not (
                row[5]
                and row[2].upper() == "INTEGER"
            )
        ]

        assert not missing, (
            "Unmapped required event columns",
            missing,
        )

        names = ", ".join(selected)
        placeholders = ", ".join(
            "?" for _ in selected
        )

        connection.execute(
            f"""
            INSERT INTO main.recovery_events
                ({names})
            VALUES ({placeholders})
            """,
            tuple(selected.values()),
        )

        connection.execute(
            """
            INSERT INTO main.recovery_execution_locks
                (lock_name, event_id, acquired_at)
            VALUES (?, ?, ?)
            """,
            (
                "GLOBAL_RECOVERY",
                event_id,
                acquired.isoformat(),
            ),
        )

        connection.commit()

        observed = datetime.now(timezone.utc)
        recorded = datetime.now(timezone.utc)

        operation_id = str(uuid4())
        attempt_id = str(uuid4())

        evidence = PostgresTrustEvidence(
            event_id=event_id,
            incident_id=incident_id,
            attempt_id=attempt_id,
            fencing_operation_id=operation_id,
            lock_acquired_at=acquired,
            cluster_uid=str(uuid4()),
            database_target_id="isolated-postgres",
            system_identifier="123456789",
            observed_at=observed,
            recorded_at=recorded,
            evidence_reference=(
                "isolated:postgres-lineage:"
                + str(uuid4())
            ),
        )

        request = FencingRequest(
            event_id=event_id,
            incident_id=incident_id,
            operation_id=operation_id,
            target_id="isolated-aws",
            requested_at=datetime.now(timezone.utc),
        )

        validator = PreFencingContextValidator(
            connection=connection,
            process_lock=lock,
        )

        validator.validate(
            event_id=event_id,
            incident_id=incident_id,
            lock_acquired_at=acquired,
        )

        service = AtomicFencingIntentService(
            connection=connection,
            process_lock=lock,
        )

        yield {
            "connection": connection,
            "path": path,
            "lock": lock,
            "trust": trust,
            "journal": journal,
            "service": service,
            "request": request,
            "evidence": evidence,
        }

    finally:
        try:
            if connection is not None:
                if connection.in_transaction:
                    connection.rollback()

                connection.close()
        finally:
            lock.release()


def submit(data, **changes):
    arguments = {
        "request": data["request"],
        "evidence": data["evidence"],
    }

    arguments.update(changes)

    return data["service"].record(**arguments)


def snapshot(data):
    return tuple(
        data["connection"].iterdump()
    )


def counts(data):
    connection = data["connection"]

    return tuple(
        connection.execute(
            f"SELECT COUNT(*) FROM main.{table}"
        ).fetchone()[0]
        for table in (
            "recovery_postgres_trust_evidence",
            "recovery_execution_operations",
            "recovery_execution_requests",
            "recovery_execution_journal",
        )
    )


def assert_persisted(data, entry):
    request = data["request"]
    evidence = data["evidence"]

    assert entry.status is JournalStatus.INTENT_RECORDED
    assert entry.revision == 0

    assert entry.operation.operation_id == (
        request.operation_id
    )

    assert data["trust"].load(
        fencing_operation_id=request.operation_id,
    ) == evidence

    assert data["journal"].get_history(
        request.operation_id
    ) == (entry,)

    operation, payload = (
        data["journal"].load_durable_request(
            operation_id=request.operation_id,
        )
    )

    assert operation == entry.operation

    assert restore_journal_request(
        operation=operation,
        request_json=payload,
    ) == request

    assert counts(data) == (1, 1, 1, 1)

    assert not data["connection"].in_transaction

    data["lock"].assert_owned()


def test_atomic_commit(atomic_context):
    data = atomic_context

    assert counts(data) == (0, 0, 0, 0)

    entry = submit(data)

    assert_persisted(data, entry)


def test_durable_reopen(atomic_context):
    data = atomic_context
    entry = submit(data)

    connection = sqlite3.connect(data["path"])

    try:
        connection.execute("PRAGMA foreign_keys=ON")

        trust = PostgresTrustRepository(
            connection=connection,
            process_lock=data["lock"],
        )

        journal = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        assert trust.load(
            fencing_operation_id=(
                entry.operation.operation_id
            ),
        ) == data["evidence"]

        assert journal.get_history(
            entry.operation.operation_id
        ) == (entry,)

        operation, payload = (
            journal.load_durable_request(
                operation_id=entry.operation.operation_id,
            )
        )

        assert restore_journal_request(
            operation=operation,
            request_json=payload,
        ) == data["request"]

    finally:
        connection.close()


@pytest.mark.parametrize("table", [
    "recovery_execution_operations",
    "recovery_execution_requests",
    "recovery_execution_journal",
])
def test_actual_journal_write_failure(
    atomic_context, table,
):
    data = atomic_context
    connection = data["connection"]

    # Inject an actual SQLite write failure on an
    # isolated application table.
    connection.execute(
        f"""
        CREATE TEMP TRIGGER injected_write_failure
        BEFORE INSERT ON main.{table}
        BEGIN
            SELECT RAISE(
                ABORT,
                'Injected journal write failure'
            );
        END
        """
    )

    before = snapshot(data)

    with pytest.raises(
        sqlite3.DatabaseError,
        match="Injected journal write failure",
    ):
        submit(data)

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before
    assert not connection.in_transaction

    data["lock"].assert_owned()


def test_duplicate_execution_blocked(atomic_context):
    data = atomic_context

    entry = submit(data)
    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data)

    assert snapshot(data) == before

    assert_persisted(data, entry)


def test_orphan_evidence_blocks_new_intent(
    atomic_context,
):
    data = atomic_context

    data["trust"].record(
        evidence=data["evidence"],
    )

    before = snapshot(data)

    with pytest.raises(
        AtomicFencingIntentError,
        match="Existing trust evidence",
    ):
        submit(data)

    assert counts(data) == (1, 0, 0, 0)
    assert snapshot(data) == before


@pytest.mark.parametrize("field", [
    "event_id",
    "incident_id",
    "operation_id",
])
def test_request_identity_mismatch(
    atomic_context, field,
):
    data = atomic_context

    request = data["request"].model_copy(
        update={field: str(uuid4())},
    )

    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data, request=request)

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before


def test_lock_generation_mismatch(atomic_context):
    data = atomic_context

    evidence = replace(
        data["evidence"],
        lock_acquired_at=(
            data["evidence"].lock_acquired_at
            - timedelta(seconds=1)
        ),
    )

    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data, evidence=evidence)

    assert snapshot(data) == before
    assert counts(data) == (0, 0, 0, 0)


def test_nonisolated_evidence_blocked(atomic_context):
    data = atomic_context

    evidence = replace(
        data["evidence"],
        evidence_reference="live:untrusted",
    )

    with pytest.raises(
        AtomicFencingIntentError,
        match="Isolated lineage evidence required",
    ):
        submit(data, evidence=evidence)

    assert counts(data) == (0, 0, 0, 0)


def test_request_before_evidence_blocked(
    atomic_context,
):
    data = atomic_context

    request = data["request"].model_copy(
        update={
            "requested_at": (
                data["evidence"].recorded_at
                - timedelta(microseconds=1)
            )
        }
    )

    with pytest.raises(PermissionError):
        submit(data, request=request)

    assert counts(data) == (0, 0, 0, 0)


def test_active_transaction_preserved(
    atomic_context,
):
    data = atomic_context
    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            RuntimeError,
            match=r"^Idle connection required$",
        ):
            submit(data)

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert counts(data) == (0, 0, 0, 0)


def test_postcommit_failure_preserves_records(
    atomic_context, monkeypatch,
):
    data = atomic_context

    def fail_readback(**kwargs):
        raise RuntimeError(
            "Injected postcommit readback failure"
        )

    # Public load is called after commit.
    # Transactional insert/readback remain real.
    with monkeypatch.context() as patch:
        patch.setattr(
            data["service"]._trust,
            "load",
            fail_readback,
        )

        with pytest.raises(
            RuntimeError,
            match="Injected postcommit readback failure",
        ):
            submit(data)

    assert counts(data) == (1, 1, 1, 1)

    history = data["journal"].get_history(
        data["request"].operation_id
    )

    assert len(history) == 1

    assert_persisted(data, history[0])

    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data)

    assert snapshot(data) == before


def test_intent_does_not_authorize_dispatch(
    atomic_context,
):
    data = atomic_context
    entry = submit(data)

    assert entry.status is JournalStatus.INTENT_RECORDED
    assert entry.revision == 0

    assert entry.executor is None
    assert entry.execution_completed_at is None
    assert entry.verifier is None
    assert entry.verified_at is None

    assert_persisted(data, entry)
