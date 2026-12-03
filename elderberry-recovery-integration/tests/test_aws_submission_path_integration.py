from contextlib import closing
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.db import database
from app.core.recovery_process_lock import RecoveryProcessLock
from app.db.aws_submission_guard import AWSSubmissionGuard
from app.db.aws_fencing_record_repository import AWSFencingRecordRepository
from app.db.aws_polling_repository import AWSPollingRepository
from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)
from app.models.primary_fencing import FencingRequest
from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)
from app.services.recovery_execution_journal import (
    RecoveryExecutionJournalService,
    build_journal_operation,
)
from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)
from app.services.aws_fencing_plan import AWSFencingPlan
from app.services.aws_fencing_execution import (
    record_synthetic_submission,
)
from app.services.aws_fencing_polling import (
    AWSFencingPollingDecision,
)
from app.services.aws_polling_completion import complete_polling
from app.services.aws_durable_fencing_evidence import (
    assess_durable_fencing_evidence,
)


@pytest.fixture
def submission_context(tmp_path, monkeypatch):

    path = tmp_path / "submission.sqlite3"

    monkeypatch.setattr(database, "DB_PATH", path)

    database.init_db()

    lock_dir = tmp_path / "lock"
    lock_dir.mkdir(mode=0o700)

    lock = RecoveryProcessLock(lock_dir)

    with lock, closing(database.get_connection()) as connection:

        assert connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] == 1

        assert not connection.in_transaction

        now = datetime.now(timezone.utc)

        event_id = str(uuid4())
        incident_id = str(uuid4())
        operation_id = str(uuid4())
        attempt_id = str(uuid4())

        lock_time = now - timedelta(seconds=10)

        arn = (
            "arn:aws:eks:ap-northeast-2:123456789012:"
            "nodegroup/example-eks-cluster/synthetic-group/"
            + str(uuid4())
        )

        request = FencingRequest(
            event_id=event_id,
            incident_id=incident_id,
            operation_id=operation_id,
            target_id=arn,
            requested_at=now-timedelta(seconds=5),
        )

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
            ) VALUES (
                ?, ?, 'SITE_OUTAGE', 'test',
                ?, 'Synthetic outage',
                'VALIDATING', 'Synthetic test', 'OPEN'
            )
        """, (
            event_id,
            incident_id,
            lock_time.isoformat(),
        ))

        connection.execute("""
            INSERT INTO recovery_execution_locks (
                lock_name,
                event_id,
                acquired_at
            ) VALUES ('GLOBAL_RECOVERY', ?, ?)
        """, (
            event_id,
            lock_time.isoformat(),
        ))

        connection.commit()

        repository = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        journal = RecoveryExecutionJournalService(
            repository=repository,
        )

        operation = build_journal_operation(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_time,
        )

        journal.record_intent(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_time,
        )

        intent = repository.get_latest(operation_id)

        assert intent.status is JournalStatus.INTENT_RECORDED

        plan = AWSFencingPlan(
            operation_id=operation_id,
            cluster_arn=(
                "arn:aws:eks:ap-northeast-2:"
                "123456789012:cluster/example-eks-cluster"
            ),
            cluster_created_at=now-timedelta(days=1),
            nodegroup_arn=arn,
            nodegroup_name="synthetic-group",
            original_max_size=2,
            original_instance_ids=("i-synthetic",),
            asg_names=("synthetic-asg",),
            client_request_token="a"*64,
            planned_at=datetime.now(timezone.utc),
        )

        aws = AWSFencingRecordRepository(connection)

        connection.execute("BEGIN IMMEDIATE")

        try:
            aws.save_plan(request=request, plan=plan)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise

        dispatch = JournalEntry(
            operation=operation,
            status=JournalStatus.DISPATCHING,
            revision=1,
            recorded_at=datetime.now(timezone.utc),
            reason="Synthetic authorized dispatch",
        )

        repository.append_entry(
            entry=dispatch,
            expected_revision=0,
        )

        dispatch = repository.get_latest(operation_id)

        assert dispatch.status is JournalStatus.DISPATCHING

        stage = RecoveryStageExecutionService(
            connection=connection,
            process_lock=lock,
            attempt_id=attempt_id,
            lock_acquired_at=lock_time,
        )

        update_id = str(uuid4())

        response = {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
            "update": {
                "id": update_id,
                "type": "ConfigUpdate",
                "status": "InProgress",
                "errors": [],
            },
        }

        yield {
            "connection": connection,
            "lock": lock,
            "repository": repository,
            "request": request,
            "plan": plan,
            "dispatch": dispatch,
            "stage": stage,
            "aws": aws,
            "operation_id": operation_id,
            "update_id": update_id,
            "response": response,
        }


def assert_no_authority(decision):

    for name in (
        "promotion_authorized",
        "retry_authorized",
        "lock_release_authorized",
        "persistent_fence_confirmed",
        "write_block_confirmed",
    ):
        if hasattr(decision, name):
            assert getattr(decision, name) is False


def submit(ctx):

    return record_synthetic_submission(
        connection=ctx["connection"],
        process_lock=ctx["lock"],
        stage_service=ctx["stage"],
        request=ctx["request"],
        plan=ctx["plan"],
        dispatch=ctx["dispatch"],
        synthetic_response=ctx["response"],
    )


def complete(ctx):

    return complete_polling(
        connection=ctx["connection"],
        process_lock=ctx["lock"],
        operation_id=ctx["operation_id"],
        decision=AWSFencingPollingDecision(
            reason="INDEPENDENT_FENCING_VERIFICATION_REQUIRED",
            update_id=ctx["update_id"],
            update_status="Successful",
            attempts=1,
            reconcile_required=False,
            verification_candidate=True,
        ),
    )


def assess(ctx):

    connection = ctx["connection"]
    operation_id = ctx["operation_id"]

    latest = ctx["repository"].get_latest(operation_id)

    def context_guard():

        ctx["lock"].assert_owned()

        return (
            not connection.in_transaction
            and ctx["repository"].get_latest(operation_id)
                == latest
        )

    return assess_durable_fencing_evidence(
        connection=connection,
        process_lock=ctx["lock"],
        operation_id=operation_id,
        observation_checked_at=datetime.now(timezone.utc),
        context_guard=context_guard,
    )


def test_submission_receipt_persistence(submission_context):

    ctx = submission_context

    decision = submit(ctx)

    assert decision.receipt_persisted is True
    assert decision.journal_result_persisted is True
    assert decision.reconcile_required is False
    assert decision.update_id == ctx["update_id"]

    assert_no_authority(decision)

    record = ctx["aws"].load(
        operation_id=ctx["operation_id"],
    )

    assert record["state"] == "RECEIPT_RECORDED"
    assert record["update_id"] == ctx["update_id"]

    guard = AWSSubmissionGuard(
        connection=ctx["connection"],
        process_lock=ctx["lock"],
    ).load(operation_id=ctx["operation_id"])

    assert guard["state"] == "RECEIPT_CONFIRMED"
    assert guard["update_id"] == ctx["update_id"]
    assert guard["retry_authorized"] is False
    assert guard["live_mutation_authorized"] is False

    latest = ctx["repository"].get_latest(
        ctx["operation_id"]
    )

    assert latest.status is JournalStatus.RESULT_RECORDED
    assert latest.revision == 2
    assert latest.execution_evidence_reference == (
        "aws:eks:update:" + ctx["update_id"]
    )


def test_submission_polling_durable_evidence(submission_context):

    ctx = submission_context

    submission = submit(ctx)

    assert submission.journal_result_persisted is True

    completion = complete(ctx)

    assert completion.outcome_persisted is True
    assert completion.verification_candidate is True

    assert_no_authority(completion)

    connection = ctx["connection"]

    before = tuple(connection.iterdump())
    changes = connection.total_changes

    decision = assess(ctx)

    assert decision.valid is True, decision.reason
    assert decision.update_id == ctx["update_id"]

    for name in (
        "promotion_authorized",
        "retry_authorized",
        "lock_release_authorized",
        "persistent_fence_confirmed",
        "write_block_confirmed",
    ):
        assert getattr(decision, name) is False

    assert tuple(connection.iterdump()) == before
    assert connection.total_changes == changes
    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert not connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall()

    assert ctx["repository"].get_latest(
        ctx["operation_id"]
    ).status is JournalStatus.RESULT_RECORDED


def test_missing_polling_blocks_evidence(submission_context):

    ctx = submission_context

    submission = submit(ctx)

    assert submission.journal_result_persisted is True

    decision = assess(ctx)

    assert decision.valid is False
    assert_no_authority(decision)


def test_submission_preserves_recovery_lock(submission_context):

    ctx = submission_context

    submission = submit(ctx)

    assert submission.journal_result_persisted is True

    completion = complete(ctx)

    assert completion.verification_candidate is True

    connection = ctx["connection"]

    row = connection.execute("""
        SELECT e.status, e.incident_status, l.event_id
        FROM recovery_events AS e
        JOIN recovery_execution_locks AS l
          ON l.event_id = e.event_id
        WHERE e.event_id = ?
          AND l.lock_name = 'GLOBAL_RECOVERY'
    """, (ctx["request"].event_id,)).fetchone()

    assert tuple(row) == (
        "VALIDATING",
        "OPEN",
        ctx["request"].event_id,
    )

    assert not connection.in_transaction


def test_submission_combined_evidence(submission_context):

    from app.models.primary_fencing import (
        FencingExecutionResult,
        FencingVerificationResult,
    )

    from app.services.aws_combined_fencing_evidence import (
        assess_combined_fencing_evidence,
    )

    ctx = submission_context

    submission = submit(ctx)

    assert submission.journal_result_persisted is True

    completion = complete(ctx)

    assert completion.verification_candidate is True

    connection = ctx["connection"]

    latest = ctx["repository"].get_latest(
        ctx["operation_id"]
    )

    execution = FencingExecutionResult(
        request=ctx["request"],
        status="REQUESTED",
        executor=latest.executor,
        completed_at=latest.execution_completed_at,
        reason="AWS_UPDATE_ACCEPTED_NOT_VERIFIED",
    )

    observation = FencingVerificationResult(
        request=ctx["request"],
        status="VERIFIED",
        verifier="test:independent-fencing",
        checked_at=datetime.now(timezone.utc),
        reason="Synthetic observation for integration test",
        evidence_reference="test:submission-combined",
        write_block_confirmed=True,
        persistent_fence_confirmed=True,
    )

    def guard():

        ctx["lock"].assert_owned()

        return (
            not connection.in_transaction
            and ctx["repository"].get_latest(
                ctx["operation_id"]
            ) == latest
        )

    before = tuple(connection.iterdump())
    changes = connection.total_changes

    decision = assess_combined_fencing_evidence(
        request=ctx["request"],
        execution=execution,
        observation=observation,
        configured_target_id=ctx["request"].target_id,
        expected_verifier=observation.verifier,
        execution_evidence_reference=(
            latest.execution_evidence_reference
        ),
        journal_repository=ctx["repository"],
        process_lock=ctx["lock"],
        context_guard=guard,
    )

    assert decision.valid is True, decision.reason
    assert decision.update_id == ctx["update_id"]

    for name in (
        "promotion_authorized",
        "retry_authorized",
        "lock_release_authorized",
        "persistent_fence_confirmed",
        "write_block_confirmed",
    ):
        assert getattr(decision, name) is False

    assert tuple(connection.iterdump()) == before
    assert connection.total_changes == changes
    assert not connection.in_transaction

    assert ctx["repository"].get_latest(
        ctx["operation_id"]
    ).status is JournalStatus.RESULT_RECORDED


def test_durable_request_restored_after_reopen(
    submission_context,
):
    import sqlite3
    from contextlib import closing

    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )
    from app.services.recovery_execution_journal import (
        RecoveryExecutionJournalService,
    )

    ctx = submission_context

    connection = ctx["connection"]

    path = connection.execute(
        "PRAGMA database_list"
    ).fetchone()[2]

    original = ctx["request"]

    with closing(sqlite3.connect(path)) as reader:

        reader.row_factory = sqlite3.Row

        reader.execute("PRAGMA foreign_keys=ON")

        repository = RecoveryExecutionJournalRepository(
            connection=reader,
        )

        service = RecoveryExecutionJournalService(
            repository=repository,
        )

        restored = service.restore_request(
            operation_id=original.operation_id,
        )

        assert restored == original
        assert type(restored) is type(original)

        assert not reader.in_transaction

        assert repository.get_latest(
            original.operation_id
        ) == ctx["dispatch"]

        assert reader.execute(
            "PRAGMA integrity_check"
        ).fetchone()[0] == "ok"

        assert not reader.execute(
            "PRAGMA foreign_key_check"
        ).fetchall()


def test_durable_request_tampering_blocked(
    submission_context,
):
    import json

    import pytest

    from app.services.recovery_execution_journal import (
        RecoveryExecutionJournalService,
        JournalRequestError,
    )

    ctx = submission_context

    connection = ctx["connection"]

    operation_id = ctx["operation_id"]

    original = connection.execute("""
        SELECT request_json
        FROM recovery_execution_requests
        WHERE operation_id = ?
    """, (operation_id,)).fetchone()[0]

    payload = json.loads(original)

    payload["target_id"] = "altered-target"

    connection.execute("""
        UPDATE recovery_execution_requests
        SET request_json = ?
        WHERE operation_id = ?
    """, (
        json.dumps(payload),
        operation_id,
    ))

    connection.commit()

    service = RecoveryExecutionJournalService(
        repository=ctx["repository"],
    )

    with pytest.raises(JournalRequestError):
        service.restore_request(
            operation_id=operation_id,
        )

    assert not connection.in_transaction

    assert ctx["repository"].get_latest(
        operation_id
    ) == ctx["dispatch"]


def test_missing_durable_request_blocked(
    submission_context,
):
    import pytest

    from app.db.recovery_request_store import (
        RecoveryRequestStoreError,
    )

    from app.services.recovery_execution_journal import (
        RecoveryExecutionJournalService,
    )

    ctx = submission_context

    connection = ctx["connection"]

    connection.execute("""
        DELETE FROM recovery_execution_requests
        WHERE operation_id = ?
    """, (ctx["operation_id"],))

    connection.commit()

    service = RecoveryExecutionJournalService(
        repository=ctx["repository"],
    )

    with pytest.raises(RecoveryRequestStoreError):
        service.restore_request(
            operation_id=ctx["operation_id"],
        )

    assert not connection.in_transaction

    assert ctx["repository"].get_latest(
        ctx["operation_id"]
    ) == ctx["dispatch"]


def test_durable_request_intent_atomic_rollback(
    submission_context,
    monkeypatch,
):
    from datetime import datetime, timedelta, timezone
    from uuid import uuid4

    import pytest

    from app.services.recovery_execution_journal import (
        RecoveryExecutionJournalService,
    )

    ctx = submission_context

    connection = ctx["connection"]

    now = datetime.now(timezone.utc)

    event_id = str(uuid4())
    incident_id = str(uuid4())
    operation_id = str(uuid4())
    attempt_id = str(uuid4())

    lock_time = now - timedelta(seconds=10)

    # Isolated pytest database only.
    connection.execute("""
        DELETE FROM recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
    """)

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
        ) VALUES (
            ?, ?, 'SITE_OUTAGE', 'test',
            ?, 'Synthetic outage',
            'VALIDATING', 'Synthetic test', 'OPEN'
        )
    """, (
        event_id,
        incident_id,
        lock_time.isoformat(),
    ))

    connection.execute("""
        INSERT INTO recovery_execution_locks (
            lock_name,
            event_id,
            acquired_at
        ) VALUES ('GLOBAL_RECOVERY', ?, ?)
    """, (
        event_id,
        lock_time.isoformat(),
    ))

    connection.commit()

    request = ctx["request"].model_copy(
        update={
            "event_id": event_id,
            "incident_id": incident_id,
            "operation_id": operation_id,
            "requested_at": (
                now - timedelta(seconds=5)
            ),
        }
    )

    repository = ctx["repository"]

    service = RecoveryExecutionJournalService(
        repository=repository,
    )

    reached = []

    def fail_after_request_insert(entry):

        count = connection.execute("""
            SELECT COUNT(*)
            FROM recovery_execution_requests
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()[0]

        assert count == 1

        reached.append(True)

        raise RuntimeError(
            "Injected intent insertion failure"
        )

    monkeypatch.setattr(
        repository,
        "_insert_entry",
        fail_after_request_insert,
    )

    with pytest.raises(Exception) as caught:
        service.record_intent(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_time,
        )

    assert reached == [True]

    error = caught.value
    messages = []

    while error is not None:
        messages.append(str(error))
        error = error.__cause__

    assert any(
        "Injected intent insertion failure" in message
        for message in messages
    )

    assert not connection.in_transaction

    for table in (
        "recovery_execution_operations",
        "recovery_execution_requests",
        "recovery_execution_journal",
    ):
        assert connection.execute(
            f"SELECT COUNT(*) FROM {table} "
            "WHERE operation_id = ?",
            (operation_id,),
        ).fetchone()[0] == 0



def test_runtime_context_restoration(
    submission_context,
):
    from app.services.recovery_runtime_context import (
        restore_runtime_context,
    )

    ctx = submission_context

    restored = restore_runtime_context(
        connection=ctx["connection"],
        process_lock=ctx["lock"],
        entry=ctx["dispatch"],
    )

    assert restored.request == ctx["request"]
    assert restored.entry == ctx["dispatch"]

    assert not restored.dispatch_authorized
    assert not restored.promotion_authorized
    assert not restored.retry_authorized
    assert not restored.lock_release_authorized

    assert not ctx["connection"].in_transaction

    assert ctx["repository"].get_latest(
        ctx["operation_id"]
    ) == ctx["dispatch"]


def test_runtime_context_stale_revision_blocked(
    submission_context,
):
    import pytest

    from app.services.recovery_runtime_context import (
        restore_runtime_context,
    )

    ctx = submission_context

    history = ctx["repository"]._load_history(
        ctx["operation_id"]
    )

    assert len(history) == 2

    with pytest.raises(
        RuntimeError,
        match="Runtime journal revision changed",
    ):
        restore_runtime_context(
            connection=ctx["connection"],
            process_lock=ctx["lock"],
            entry=history[0],
        )


def test_runtime_context_missing_request_blocked(
    submission_context,
):
    import pytest

    from app.db.recovery_request_store import (
        RecoveryRequestStoreError,
    )

    from app.services.recovery_runtime_context import (
        restore_runtime_context,
    )

    ctx = submission_context

    connection = ctx["connection"]

    connection.execute("""
        DELETE FROM recovery_execution_requests
        WHERE operation_id = ?
    """, (ctx["operation_id"],))

    connection.commit()

    with pytest.raises(RecoveryRequestStoreError):
        restore_runtime_context(
            connection=connection,
            process_lock=ctx["lock"],
            entry=ctx["dispatch"],
        )

    assert not connection.in_transaction


def test_runtime_context_lock_loss_blocked(
    submission_context,
):
    import pytest

    from app.services.recovery_runtime_context import (
        restore_runtime_context,
    )

    ctx = submission_context

    lock = ctx["lock"]

    lock.release()

    try:
        with pytest.raises(Exception) as caught:
            restore_runtime_context(
                connection=ctx["connection"],
                process_lock=lock,
                entry=ctx["dispatch"],
            )

        assert "lock" in str(caught.value).lower()

    finally:
        lock.acquire()


def load_runtime_cycle():
    import importlib.util
    from pathlib import Path

    path = (
        Path(__file__).resolve().parents[1]
        / "tools"
        / "run_recovery_worker.py"
    )

    spec = importlib.util.spec_from_file_location(
        "isolated_recovery_runtime",
        path,
    )

    module = importlib.util.module_from_spec(spec)

    spec.loader.exec_module(module)

    return module.run_runtime_cycle


def runtime_test_worker(ctx):
    from types import SimpleNamespace
    from unittest.mock import Mock

    return SimpleNamespace(
        _connection=ctx["connection"],
        _process_lock=ctx["lock"],
        recover_aws_submission=Mock(
            return_value=SimpleNamespace(
                reason="SYNTHETIC_RECEIPT_REVIEW",
            )
        ),
        recover_cnpg_submission=Mock(
            side_effect=AssertionError(
                "Unexpected CNPG recovery"
            )
        ),
        run_live_validation=Mock(
            side_effect=AssertionError(
                "Unexpected new validation"
            )
        ),
    )


def test_actual_runtime_restores_request(
    submission_context,
    monkeypatch,
):
    ctx = submission_context

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    worker = runtime_test_worker(ctx)

    result = load_runtime_cycle()(worker)

    assert result["request_restored"] is True

    assert result["operation_id"] == ctx["operation_id"]

    assert result["reason"] == (
        "SYNTHETIC_RECEIPT_REVIEW"
    )

    worker.recover_aws_submission.assert_called_once_with(
        operation_id=ctx["operation_id"],
    )

    assert result["dispatch_authorized"] is False
    assert result["promotion_authorized"] is False
    assert result["lock_release_authorized"] is False

    assert not ctx["connection"].in_transaction


@pytest.mark.parametrize(
    "corruption",
    ["missing", "modified"],
)
def test_actual_runtime_invalid_request_holds(
    submission_context,
    monkeypatch,
    corruption,
):
    import json

    ctx = submission_context
    connection = ctx["connection"]

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    operation_id = ctx["operation_id"]

    if corruption == "missing":
        connection.execute("""
            DELETE FROM recovery_execution_requests
            WHERE operation_id = ?
        """, (operation_id,))

    else:
        raw = connection.execute("""
            SELECT request_json
            FROM recovery_execution_requests
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()[0]

        payload = json.loads(raw)
        payload["target_id"] = "modified-target"

        connection.execute("""
            UPDATE recovery_execution_requests
            SET request_json = ?
            WHERE operation_id = ?
        """, (
            json.dumps(payload),
            operation_id,
        ))

    connection.commit()

    worker = runtime_test_worker(ctx)

    result = load_runtime_cycle()(worker)

    assert result["reason"] == (
        "DURABLE_RUNTIME_CONTEXT_REVIEW_REQUIRED"
    )

    assert result["state_transition"] == "HOLD"

    worker.recover_aws_submission.assert_not_called()
    worker.recover_cnpg_submission.assert_not_called()
    worker.run_live_validation.assert_not_called()

    assert result["dispatch_authorized"] is False
    assert result["promotion_authorized"] is False
    assert result["lock_release_authorized"] is False

    assert connection.execute("""
        SELECT status
        FROM recovery_events
        WHERE event_id = ?
    """, (
        ctx["request"].event_id,
    )).fetchone()[0] == "HOLD"

    assert connection.execute("""
        SELECT COUNT(*)
        FROM recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
    """, (
        ctx["request"].event_id,
    )).fetchone()[0] == 1

    assert ctx["repository"].get_latest(
        operation_id
    ) == ctx["dispatch"]

    assert not connection.in_transaction

    repeated = load_runtime_cycle()(worker)

    assert repeated["reason"] == (
        "EXISTING_EXECUTION_HELD"
    )

    worker.recover_aws_submission.assert_not_called()


def test_actual_runtime_foreign_keys_disabled_blocked(
    submission_context,
    monkeypatch,
):
    ctx = submission_context
    connection = ctx["connection"]

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    assert not connection.in_transaction

    connection.execute("PRAGMA foreign_keys=OFF")

    assert connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] == 0

    worker = runtime_test_worker(ctx)

    try:
        with pytest.raises(
            RuntimeError,
            match="Foreign keys required",
        ):
            load_runtime_cycle()(worker)

        worker.recover_aws_submission.assert_not_called()
        worker.recover_cnpg_submission.assert_not_called()
        worker.run_live_validation.assert_not_called()

    finally:
        connection.execute("PRAGMA foreign_keys=ON")

    assert connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] == 1


@pytest.mark.parametrize(
    "already_held",
    [False, True],
)
def test_actual_runtime_durable_interruption(
    submission_context,
    monkeypatch,
    already_held,
):
    from app.services.recovery_execution_journal import (
        RecoveryExecutionJournalService,
    )

    ctx = submission_context

    connection = ctx["connection"]
    repository = ctx["repository"]
    request = ctx["request"]

    operation = ctx["dispatch"].operation

    service = RecoveryExecutionJournalService(
        repository=repository,
    )

    values = {
        "request": request,
        "attempt_id": operation.attempt_id,
        "lock_acquired_at": operation.lock_acquired_at,
    }

    service.record_reconcile_required(
        **values,
        reason="Synthetic interrupted submission",
    )

    if already_held:
        service.record_hold(
            **values,
            reason="Synthetic interrupted journal",
        )

    before = repository.get_latest(
        operation.operation_id
    )

    expected = (
        JournalStatus.HOLD
        if already_held
        else JournalStatus.RECONCILE_REQUIRED
    )

    assert before.status is expected

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    worker = runtime_test_worker(ctx)

    cycle = load_runtime_cycle()

    result = cycle(worker)

    assert result["request_restored"] is True
    assert result["journal_hold_recorded"] is True
    assert result["state_transition"] == "HOLD"

    assert result["automatic_retry_authorized"] is False
    assert result["dispatch_authorized"] is False
    assert result["promotion_authorized"] is False
    assert result["lock_release_authorized"] is False

    saved = repository.get_latest(
        operation.operation_id
    )

    assert saved.status is JournalStatus.HOLD
    assert saved.operation == operation

    assert saved.revision == (
        before.revision
        if already_held
        else before.revision + 1
    )

    assert connection.execute("""
        SELECT status
        FROM recovery_events
        WHERE event_id = ?
    """, (request.event_id,)).fetchone()[0] == "HOLD"

    assert connection.execute("""
        SELECT COUNT(*)
        FROM recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
    """, (request.event_id,)).fetchone()[0] == 1

    assert not connection.in_transaction

    repeated = cycle(worker)

    assert repeated["reason"] == (
        "EXISTING_EXECUTION_HELD"
    )

    assert repository.get_latest(
        operation.operation_id
    ) == saved

    worker.recover_aws_submission.assert_not_called()
    worker.recover_cnpg_submission.assert_not_called()
    worker.run_live_validation.assert_not_called()

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert not connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall()


@pytest.mark.parametrize(
    "interruption_point",
    ["RECONCILE_REQUIRED", "HOLD"],
)
def test_runtime_reopened_database_interruption(
    submission_context,
    monkeypatch,
    interruption_point,
):
    import sqlite3
    from contextlib import closing

    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )

    from app.services.recovery_execution_journal import (
        RecoveryExecutionJournalService,
    )

    ctx = submission_context

    original = ctx["connection"]
    lock = ctx["lock"]
    request = ctx["request"]
    operation = ctx["dispatch"].operation

    path = original.execute(
        "PRAGMA database_list"
    ).fetchone()[2]

    journal = RecoveryExecutionJournalService(
        repository=ctx["repository"],
    )

    values = {
        "request": request,
        "attempt_id": operation.attempt_id,
        "lock_acquired_at": operation.lock_acquired_at,
    }

    journal.record_reconcile_required(
        **values,
        reason="Synthetic restart interruption",
    )

    if interruption_point == "HOLD":
        journal.record_hold(
            **values,
            reason="Synthetic journal-only hold",
        )

    assert not original.in_transaction

    previous = ctx["repository"].get_latest(
        operation.operation_id
    )

    assert previous.status.value == interruption_point

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    # Close the original connection and simulate
    # process-lock release and reacquisition.
    original.close()
    lock.release()

    try:
        lock.acquire()

        with closing(
            sqlite3.connect(path)
        ) as reopened:

            reopened.row_factory = sqlite3.Row

            reopened.execute(
                "PRAGMA foreign_keys=ON"
            )

            repository = (
                RecoveryExecutionJournalRepository(
                    connection=reopened,
                )
            )

            assert repository.get_latest(
                operation.operation_id
            ) == previous

            service = RecoveryExecutionJournalService(
                repository=repository,
            )

            assert service.restore_request(
                operation_id=operation.operation_id,
            ) == request

            worker = runtime_test_worker({
                "connection": reopened,
                "lock": lock,
            })

            result = load_runtime_cycle()(worker)

            assert result["state_transition"] == "HOLD"
            assert result["journal_hold_recorded"] is True

            saved = repository.get_latest(
                operation.operation_id
            )

            assert saved.status is JournalStatus.HOLD
            assert saved.operation == operation

            assert saved.revision == (
                previous.revision
                if interruption_point == "HOLD"
                else previous.revision + 1
            )

            worker.recover_aws_submission.assert_not_called()
            worker.recover_cnpg_submission.assert_not_called()
            worker.run_live_validation.assert_not_called()

            assert not reopened.in_transaction

        lock.release()
        lock.acquire()

        with closing(
            sqlite3.connect(path)
        ) as restarted:

            restarted.row_factory = sqlite3.Row

            restarted.execute(
                "PRAGMA foreign_keys=ON"
            )

            repository = (
                RecoveryExecutionJournalRepository(
                    connection=restarted,
                )
            )

            worker = runtime_test_worker({
                "connection": restarted,
                "lock": lock,
            })

            before = "\n".join(
                restarted.iterdump()
            )

            result = load_runtime_cycle()(worker)

            assert result["reason"] == (
                "EXISTING_EXECUTION_HELD"
            )

            assert result["dispatch_authorized"] is False
            assert result["promotion_authorized"] is False
            assert result["lock_release_authorized"] is False

            assert repository.get_latest(
                operation.operation_id
            ) == saved

            assert restarted.execute("""
                SELECT status
                FROM recovery_events
                WHERE event_id = ?
            """, (
                request.event_id,
            )).fetchone()[0] == "HOLD"

            assert restarted.execute("""
                SELECT COUNT(*)
                FROM recovery_execution_locks
                WHERE lock_name = 'GLOBAL_RECOVERY'
                  AND event_id = ?
            """, (
                request.event_id,
            )).fetchone()[0] == 1

            assert "\n".join(
                restarted.iterdump()
            ) == before

            worker.recover_aws_submission.assert_not_called()
            worker.recover_cnpg_submission.assert_not_called()
            worker.run_live_validation.assert_not_called()

            assert restarted.execute(
                "PRAGMA integrity_check"
            ).fetchone()[0] == "ok"

            assert not restarted.execute(
                "PRAGMA foreign_key_check"
            ).fetchall()

            assert not restarted.in_transaction

    finally:
        # Restore fixture lock ownership for teardown.
        lock.assert_owned()
