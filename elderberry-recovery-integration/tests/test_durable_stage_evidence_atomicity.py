from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from uuid import uuid4
import hashlib
import json
import sqlite3

import pytest

import app.db.database as database

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)
from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionResult,
    FencingExecutionStatus,
    FencingVerificationResult,
    FencingVerificationStatus,
)
from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    JournalExecutionOutcome,
)
from app.services.primary_fencing_verifier import (
    PrimaryFencingVerifier,
)
from app.services.recovery_execution_journal import (
    RecoveryExecutionJournalService,
    build_journal_operation,
)
from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)
from app.db.recovery_stage_evidence_repository import (
    RecoveryStageEvidenceRepository,
)


@pytest.fixture
def context(tmp_path, monkeypatch):

    path = tmp_path / "atomic-evidence.db"

    monkeypatch.setattr(database, "DB_PATH", path)

    database.init_db()

    lock_dir = tmp_path / "recovery-lock"
    lock_dir.mkdir(mode=0o700)

    lock = RecoveryProcessLock(lock_dir)

    now = datetime.now(timezone.utc)

    event_id = str(uuid4())
    incident_id = str(uuid4())
    operation_id = str(uuid4())
    attempt_id = str(uuid4())

    lock_time = now - timedelta(seconds=10)

    request = FencingRequest(
        event_id=event_id,
        incident_id=incident_id,
        operation_id=operation_id,
        target_id="synthetic-nodegroup",
        requested_at=now-timedelta(seconds=6),
    )

    operation = build_journal_operation(
        request=request,
        attempt_id=attempt_id,
        lock_acquired_at=lock_time,
    )

    execution = FencingExecutionResult(
        request=request,
        status=FencingExecutionStatus.REQUESTED,
        executor="aws:eks-fencing",
        completed_at=now-timedelta(seconds=3),
        reason="Synthetic execution",
    )

    reference = "aws:eks:update:" + str(uuid4())

    observation = FencingVerificationResult(
        request=request,
        status=FencingVerificationStatus.VERIFIED,
        verifier="test:independent-fencing",
        checked_at=now-timedelta(seconds=1),
        reason="Synthetic observation",
        evidence_reference="test:evidence:" + str(uuid4()),
        write_block_confirmed=True,
        persistent_fence_confirmed=True,
    )

    verifier = PrimaryFencingVerifier(
        configured_target_id=request.target_id,
        expected_executor=execution.executor,
        expected_verifier=observation.verifier,
    )

    with lock, closing(
        database.get_connection()
    ) as connection:

        connection.execute("""
            INSERT INTO recovery_events (
                event_id,
                incident_id,
                failure_type,
                source,
                detected_at,
                description,
                status,
                reason,
                incident_status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            event_id,
            incident_id,
            "SITE_OUTAGE",
            "atomic-regression-test",
            (now-timedelta(seconds=20)).isoformat(),
            "Synthetic event",
            "VALIDATING",
            "Synthetic test",
            "OPEN",
        ))

        connection.execute("""
            INSERT INTO recovery_execution_locks (
                lock_name,
                event_id,
                acquired_at
            ) VALUES (?, ?, ?)
        """, (
            "GLOBAL_RECOVERY",
            event_id,
            lock_time.isoformat(),
        ))

        connection.commit()

        journal = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        repository = RecoveryStageEvidenceRepository(
            connection=connection,
            process_lock=lock,
        )

        service = RecoveryExecutionJournalService(
            repository=journal,
        )

        journal.record_intent(
            JournalEntry(
                operation=operation,
                status=JournalStatus.INTENT_RECORDED,
                revision=0,
                recorded_at=now-timedelta(seconds=5),
                reason="Synthetic intent",
            )
        )

        journal.append_entry(
            JournalEntry(
                operation=operation,
                status=JournalStatus.DISPATCHING,
                revision=1,
                recorded_at=now-timedelta(seconds=4),
                reason="Synthetic dispatch",
            ),
            expected_revision=0,
        )

        result = JournalEntry(
            operation=operation,
            status=JournalStatus.RESULT_RECORDED,
            revision=2,
            recorded_at=now-timedelta(seconds=2),
            outcome=JournalExecutionOutcome(
                execution.status.value
            ),
            executor=execution.executor,
            execution_completed_at=execution.completed_at,
            execution_evidence_reference=reference,
            reason="Synthetic result",
        )

        journal.append_entry(
            result,
            expected_revision=1,
        )

        def verify():
            return service.record_verification(
                request=request,
                attempt_id=attempt_id,
                lock_acquired_at=lock_time,
                execution=execution,
                observation=observation,
                verifier=verifier,
                expected_verifier=observation.verifier,
                execution_evidence_reference=reference,
                stage_evidence_repository=repository,
            )

        def evidence_count():
            return connection.execute("""
                SELECT COUNT(*)
                FROM recovery_stage_evidence
                WHERE operation_id = ?
            """, (operation_id,)).fetchone()[0]

        def assert_rollback():

            assert not connection.in_transaction

            assert journal.get_latest(
                operation_id
            ) == result

            assert evidence_count() == 0

        yield {
            "path": path,
            "connection": connection,
            "lock": lock,
            "journal": journal,
            "repository": repository,
            "operation_id": operation_id,
            "verify": verify,
            "assert_rollback": assert_rollback,
            "evidence_count": evidence_count,
        }


def expect_failure(action, message):

    with pytest.raises(Exception) as caught:
        action()

    current = caught.value
    messages = []

    while current is not None:
        messages.append(str(current))
        current = current.__cause__

    assert any(
        message in item
        for item in messages
    ), messages


def test_atomic_success(context):

    saved = context["verify"]()

    assert saved.status is JournalStatus.VERIFIED
    assert saved.revision == 3

    assert not saved.execution_authorized
    assert not saved.next_stage_authorized
    assert not saved.lock_release_allowed

    repository = context["repository"]

    evidence = repository.load(
        context["operation_id"]
    )

    assert repository.assert_durable_predecessors(
        predecessors=(saved,),
        evidence=(evidence,),
    ) == (evidence,)

    with closing(
        sqlite3.connect(context["path"])
    ) as reader:

        row = reader.execute("""
            SELECT journal_revision,
                   payload_json,
                   payload_sha256
            FROM recovery_stage_evidence
        """).fetchone()

        assert row[0] == 3

        assert hashlib.sha256(
            row[1].encode("utf-8")
        ).hexdigest() == row[2]

        assert reader.execute("""
            SELECT revision, status
            FROM recovery_execution_journal
            ORDER BY revision DESC
            LIMIT 1
        """).fetchone() == (3, "VERIFIED")

        assert reader.execute(
            "PRAGMA integrity_check"
        ).fetchone()[0] == "ok"

        assert not reader.execute(
            "PRAGMA foreign_key_check"
        ).fetchall()


@pytest.mark.parametrize(
    "table,condition,message",
    [
        (
            "recovery_stage_evidence",
            "",
            "Injected evidence failure",
        ),
        (
            "recovery_execution_journal",
            "WHEN NEW.revision = 3",
            "Injected journal failure",
        ),
    ],
)
def test_insert_failure_rollback(
    context, table, condition, message
):

    connection = context["connection"]

    connection.execute(f"""
        CREATE TRIGGER injected_failure
        BEFORE INSERT ON {table}
        {condition}
        BEGIN
            SELECT RAISE(ABORT, '{message}');
        END
    """)

    connection.commit()

    expect_failure(
        context["verify"],
        message,
    )

    context["assert_rollback"]()


def test_post_evidence_failure_rollback(context):

    repository = context["repository"]

    original = repository._record_in_transaction

    def fail_after_write(*args, **kwargs):

        original(*args, **kwargs)

        assert context["evidence_count"]() == 1

        raise RuntimeError(
            "Injected post-evidence failure"
        )

    with patch.object(
        repository,
        "_record_in_transaction",
        side_effect=fail_after_write,
    ):

        expect_failure(
            context["verify"],
            "Injected post-evidence failure",
        )

    context["assert_rollback"]()


def test_lock_loss_after_evidence_write(context):

    repository = context["repository"]
    lock = context["lock"]

    original = repository._record_in_transaction

    def lose_lock(*args, **kwargs):

        original(*args, **kwargs)

        assert context["evidence_count"]() == 1

        lock.release()

    try:

        with patch.object(
            repository,
            "_record_in_transaction",
            side_effect=lose_lock,
        ):

            expect_failure(
                context["verify"],
                "Current process does not own the lock",
            )

    finally:
        lock.acquire()

    context["assert_rollback"]()


@pytest.mark.parametrize(
    "case,message",
    [
        ("missing", "Durable evidence missing"),
        ("revision", "Evidence revision mismatch"),
        ("checksum", "Evidence checksum mismatch"),
        ("payload", "Durable predecessor evidence mismatch"),
        ("supplied", "Durable predecessor evidence mismatch"),
        ("duplicate", "Duplicate durable predecessor"),
        ("count", "Invalid durable predecessor evidence count"),
        ("lock", "Current process does not own the lock"),
        ("foreign_keys", "Foreign keys required"),
        ("transaction", "Active transaction"),
    ],
)
def test_durable_guard_rejection(
    context, case, message
):

    entry = context["verify"]()

    repository = context["repository"]
    connection = context["connection"]
    operation_id = context["operation_id"]
    lock = context["lock"]

    evidence = repository.load(operation_id)

    predecessors = (entry,)
    supplied = (evidence,)

    if case == "missing":

        connection.execute(
            "DELETE FROM recovery_stage_evidence"
        )

    elif case == "revision":

        connection.execute("""
            UPDATE recovery_stage_evidence
            SET journal_revision = 2
        """)

    elif case == "checksum":

        connection.execute("""
            UPDATE recovery_stage_evidence
            SET payload_sha256 = ?
        """, ("0" * 64,))

    elif case == "payload":

        payload = json.loads(
            connection.execute("""
                SELECT payload_json
                FROM recovery_stage_evidence
            """).fetchone()[0]
        )

        payload["observation"]["reason"] = (
            "Altered observation"
        )

        raw = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )

        digest = hashlib.sha256(
            raw.encode("utf-8")
        ).hexdigest()

        connection.execute("""
            UPDATE recovery_stage_evidence
            SET payload_json = ?,
                payload_sha256 = ?
        """, (raw, digest))

    elif case == "supplied":

        supplied = (
            replace(
                evidence,
                observation=(
                    evidence.observation.model_copy(
                        update={
                            "reason": "Different observation"
                        }
                    )
                ),
            ),
        )

    elif case == "duplicate":

        predecessors = (entry, entry)
        supplied = (evidence, evidence)

    elif case == "count":

        supplied = ()

    connection.commit()

    if case == "lock":
        lock.release()

    elif case == "foreign_keys":
        connection.execute(
            "PRAGMA foreign_keys=OFF"
        )

    elif case == "transaction":
        connection.execute("BEGIN IMMEDIATE")

    try:

        expect_failure(
            lambda: repository.assert_durable_predecessors(
                predecessors=predecessors,
                evidence=supplied,
            ),
            message,
        )

    finally:

        if case == "lock":
            lock.acquire()

        elif case == "foreign_keys":
            connection.execute(
                "PRAGMA foreign_keys=ON"
            )

        elif case == "transaction":
            connection.rollback()

    assert not connection.in_transaction

    assert context["journal"].get_latest(
        operation_id
    ) == entry


def build_candidate(context):

    from app.services.recovery_predecessor_evidence import (
        PredecessorEvidence,
    )

    repository = context["repository"]
    journal = context["journal"]

    captured = {}

    def capture(entry, **kwargs):

        captured["entry"] = entry
        captured.update(kwargs)

        raise RuntimeError(
            "Candidate captured before persistence"
        )

    with patch.object(
        journal,
        "append_entry",
        side_effect=capture,
    ):

        expect_failure(
            context["verify"],
            "Candidate captured before persistence",
        )

    context["assert_rollback"]()

    assert captured["entry"].revision == 3

    assert (
        captured["stage_evidence_repository"]
        is repository
    )

    assert type(
        captured["stage_evidence"]
    ) is PredecessorEvidence

    return captured


def test_atomic_stale_revision_rejected(context):

    candidate = build_candidate(context)

    entry = candidate["entry"]

    stale = JournalEntry.model_validate({
        **entry.model_dump(),
        "revision": 2,
    })

    with pytest.raises(Exception):

        context["journal"].append_entry(
            stale,
            expected_revision=1,
            stage_evidence_repository=(
                candidate["stage_evidence_repository"]
            ),
            stage_evidence=(
                candidate["stage_evidence"]
            ),
        )

    context["assert_rollback"]()


def test_atomic_foreign_connection_rejected(context):

    candidate = build_candidate(context)

    with closing(
        sqlite3.connect(context["path"])
    ) as other:

        other.row_factory = sqlite3.Row

        other.execute("PRAGMA foreign_keys=ON")

        foreign_repository = (
            RecoveryStageEvidenceRepository(
                connection=other,
                process_lock=context["lock"],
            )
        )

        with pytest.raises(Exception):

            context["journal"].append_entry(
                candidate["entry"],
                expected_revision=2,
                stage_evidence_repository=(
                    foreign_repository
                ),
                stage_evidence=(
                    candidate["stage_evidence"]
                ),
            )

    context["assert_rollback"]()


@pytest.mark.parametrize(
    "missing",
    ["repository", "evidence"],
)
def test_atomic_incomplete_arguments_rejected(
    context, missing
):

    candidate = build_candidate(context)

    repository = candidate[
        "stage_evidence_repository"
    ]

    evidence = candidate["stage_evidence"]

    if missing == "repository":
        repository = None
    else:
        evidence = None

    with pytest.raises(Exception):

        context["journal"].append_entry(
            candidate["entry"],
            expected_revision=2,
            stage_evidence_repository=repository,
            stage_evidence=evidence,
        )

    context["assert_rollback"]()


def test_atomic_mismatched_evidence_rejected(context):

    candidate = build_candidate(context)

    evidence = candidate["stage_evidence"]

    altered = replace(
        evidence,
        execution_evidence_reference=(
            "test:incorrect-execution-reference"
        ),
    )

    with pytest.raises(Exception):

        context["journal"].append_entry(
            candidate["entry"],
            expected_revision=2,
            stage_evidence_repository=(
                candidate["stage_evidence_repository"]
            ),
            stage_evidence=altered,
        )

    context["assert_rollback"]()


def test_atomic_foreign_keys_disabled_rejected(context):

    candidate = build_candidate(context)

    connection = context["connection"]

    connection.execute("PRAGMA foreign_keys=OFF")

    assert connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] == 0

    try:

        with pytest.raises(Exception):

            context["journal"].append_entry(
                candidate["entry"],
                expected_revision=2,
                stage_evidence_repository=(
                    candidate["stage_evidence_repository"]
                ),
                stage_evidence=(
                    candidate["stage_evidence"]
                ),
            )

    finally:

        connection.execute(
            "PRAGMA foreign_keys=ON"
        )

    context["assert_rollback"]()


def test_atomic_retry_after_rollback(context):

    repository = context["repository"]

    original = repository._record_in_transaction

    def fail_once(*args, **kwargs):

        original(*args, **kwargs)

        raise RuntimeError(
            "Injected temporary persistence failure"
        )

    with patch.object(
        repository,
        "_record_in_transaction",
        side_effect=fail_once,
    ):

        expect_failure(
            context["verify"],
            "Injected temporary persistence failure",
        )

    context["assert_rollback"]()

    saved = context["verify"]()

    assert saved.status is JournalStatus.VERIFIED
    assert saved.revision == 3

    assert context["evidence_count"]() == 1

    assert repository.load(
        context["operation_id"]
    ) is not None

    assert not saved.execution_authorized
    assert not saved.next_stage_authorized


def successor_factory_context(context):
    from app.services.recovery_stage_execution import (
        RecoveryStageExecutionService,
    )

    entry = context["journal"].get_latest(
        context["operation_id"]
    )

    evidence = context["repository"].load(
        context["operation_id"]
    )

    operation = entry.operation

    service = RecoveryStageExecutionService(
        connection=context["connection"],
        process_lock=context["lock"],
        attempt_id=operation.attempt_id,
        lock_acquired_at=operation.lock_acquired_at,
    )

    return service, evidence.execution.request, entry


def successor_cnpg_fields():
    return {
        "kubernetes_cluster_id": "synthetic-onprem",
        "namespace": "database",
        "cluster_name": "example-db-onprem",
        "cluster_uid": str(uuid4()),
    }


def test_successor_factory_verified_sqlite(context):
    from app.services.recovery_request_factory import (
        build_successor_request,
    )

    from app.models.cnpg_promotion import (
        CNPGPromotionRequest,
    )

    context["verify"]()

    service, request, entry = (
        successor_factory_context(context)
    )

    connection = context["connection"]

    before = "\n".join(connection.iterdump())

    fields = successor_cnpg_fields()

    successor = build_successor_request(
        stage_service=service,
        current_request=request,
        target_fields=fields,
    )

    assert type(successor) is CNPGPromotionRequest

    assert successor.event_id == request.event_id
    assert successor.incident_id == request.incident_id

    assert successor.fencing_operation_id == (
        request.operation_id
    )

    assert successor.operation_id != request.operation_id

    for name, value in fields.items():
        assert getattr(successor, name) == value

    operation = service._operation(successor)

    assert operation.attempt_id == (
        entry.operation.attempt_id
    )

    assert operation.lock_acquired_at == (
        entry.operation.lock_acquired_at
    )

    assert operation.predecessor_operation_ids == (
        request.operation_id,
    )

    assert "\n".join(connection.iterdump()) == before

    assert not connection.in_transaction


@pytest.mark.parametrize(
    "field",
    [
        "event_id",
        "incident_id",
        "operation_id",
        "fencing_operation_id",
        "requested_at",
        "attempt_id",
        "probe_token",
    ],
)
def test_successor_factory_identity_override_blocked(
    context,
    field,
):
    from app.services.recovery_request_factory import (
        build_successor_request,
    )

    context["verify"]()

    service, request, entry = (
        successor_factory_context(context)
    )

    fields = successor_cnpg_fields()
    fields[field] = "forged-value"

    with pytest.raises(
        ValueError,
        match="Unexpected successor target fields",
    ):
        build_successor_request(
            stage_service=service,
            current_request=request,
            target_fields=fields,
        )

    assert context["journal"].get_latest(
        request.operation_id
    ) == entry


def test_successor_factory_unverified_blocked(context):
    from app.services.recovery_request_factory import (
        build_successor_request,
    )

    from app.services.recovery_stage_execution import (
        RecoveryStageExecutionService,
    )

    captured = build_candidate(context)

    evidence = captured["stage_evidence"]

    request = evidence.execution.request

    entry = context["journal"].get_latest(
        request.operation_id
    )

    assert entry.status is JournalStatus.RESULT_RECORDED

    service = RecoveryStageExecutionService(
        connection=context["connection"],
        process_lock=context["lock"],
        attempt_id=entry.operation.attempt_id,
        lock_acquired_at=entry.operation.lock_acquired_at,
    )

    with pytest.raises(
        PermissionError,
        match="Verified predecessor history required",
    ):
        build_successor_request(
            stage_service=service,
            current_request=request,
            target_fields=successor_cnpg_fields(),
        )


def test_successor_factory_real_interlock_preserved(
    context,
    monkeypatch,
):
    from app.services.automatic_recovery_worker import (
        AutomaticRecoveryWorker,
    )

    from app.services.recovery_request_factory import (
        build_successor_request,
    )

    context["verify"]()

    service, request, entry = (
        successor_factory_context(context)
    )

    successor = build_successor_request(
        stage_service=service,
        current_request=request,
        target_fields=successor_cnpg_fields(),
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    worker._connection = context["connection"]
    worker._process_lock = context["lock"]

    connection = context["connection"]

    before = "\n".join(connection.iterdump())

    with pytest.raises(
        PermissionError,
        match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
    ):
        worker.advance_verified_live_stage(
            request=request,
            stage_service=service,
            next_request=successor,
        )

    assert "\n".join(connection.iterdump()) == before

    assert context["journal"].get_latest(
        request.operation_id
    ) == entry

    assert not connection.in_transaction


@pytest.mark.parametrize(
    "corruption",
    ["missing", "checksum", "revision"],
)
def test_successor_factory_invalid_evidence_blocked(
    context,
    corruption,
):
    from app.services.recovery_request_factory import (
        build_successor_request,
    )

    context["verify"]()

    service, request, entry = (
        successor_factory_context(context)
    )

    connection = context["connection"]

    if corruption == "missing":
        connection.execute("""
            DELETE FROM recovery_stage_evidence
            WHERE operation_id = ?
        """, (request.operation_id,))

    elif corruption == "checksum":
        connection.execute("""
            UPDATE recovery_stage_evidence
            SET payload_sha256 = ?
            WHERE operation_id = ?
        """, ("0" * 64, request.operation_id))

    else:
        connection.execute("""
            UPDATE recovery_stage_evidence
            SET journal_revision = 2
            WHERE operation_id = ?
        """, (request.operation_id,))

    connection.commit()

    before = "\n".join(connection.iterdump())

    with pytest.raises(Exception):
        build_successor_request(
            stage_service=service,
            current_request=request,
            target_fields=successor_cnpg_fields(),
        )

    assert "\n".join(connection.iterdump()) == before

    assert context["journal"].get_latest(
        request.operation_id
    ) == entry

    assert not connection.in_transaction


def test_successor_factory_process_lock_required(context):
    from app.services.recovery_request_factory import (
        build_successor_request,
    )

    context["verify"]()

    service, request, entry = (
        successor_factory_context(context)
    )

    lock = context["lock"]
    connection = context["connection"]

    before = "\n".join(connection.iterdump())

    lock.release()

    try:
        with pytest.raises(Exception):
            build_successor_request(
                stage_service=service,
                current_request=request,
                target_fields=successor_cnpg_fields(),
            )
    finally:
        lock.acquire()

    assert "\n".join(connection.iterdump()) == before

    assert context["journal"].get_latest(
        request.operation_id
    ) == entry


@pytest.mark.parametrize(
    "execution_enabled",
    [False, True],
)
def test_verified_successor_worker_blocked_safely(
    context,
    monkeypatch,
    execution_enabled,
):
    from app.services.automatic_recovery_worker import (
        AutomaticRecoveryWorker,
    )

    context["verify"]()

    service, request, entry = (
        successor_factory_context(context)
    )

    connection = context["connection"]

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    worker._connection = connection
    worker._process_lock = context["lock"]

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        str(execution_enabled).lower(),
    )

    before = "\n".join(connection.iterdump())

    reason = (
        "EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED"
        if execution_enabled
        else "LIVE_RECOVERY_EXECUTION_DISABLED"
    )

    with pytest.raises(
        PermissionError,
        match=reason,
    ):
        worker.run_verified_successor_cycle(
            request=request,
            stage_service=service,
            target_fields=successor_cnpg_fields(),
        )

    assert "\n".join(connection.iterdump()) == before

    assert context["journal"].get_latest(
        request.operation_id
    ) == entry

    assert not connection.in_transaction


def test_verified_successor_worker_unverified_blocked(
    context,
    monkeypatch,
):
    from app.services.automatic_recovery_worker import (
        AutomaticRecoveryWorker,
    )

    from app.services.recovery_stage_execution import (
        RecoveryStageExecutionService,
    )

    captured = build_candidate(context)

    request = captured[
        "stage_evidence"
    ].execution.request

    entry = context["journal"].get_latest(
        request.operation_id
    )

    service = RecoveryStageExecutionService(
        connection=context["connection"],
        process_lock=context["lock"],
        attempt_id=entry.operation.attempt_id,
        lock_acquired_at=entry.operation.lock_acquired_at,
    )

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    worker._connection = context["connection"]
    worker._process_lock = context["lock"]

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    with pytest.raises(
        PermissionError,
        match="LIVE_STAGE_NOT_VERIFIED",
    ):
        worker.run_verified_successor_cycle(
            request=request,
            stage_service=service,
            target_fields=successor_cnpg_fields(),
        )

    assert context["journal"].get_latest(
        request.operation_id
    ) == entry
