"""Offline AWS fencing persistence integration tests."""

import sqlite3

from contextlib import closing
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.models.primary_fencing import FencingRequest

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.services.recovery_execution_journal import (
    RecoveryExecutionJournalService,
    build_journal_operation,
)

from app.db.aws_fencing_record_repository import (
    AWSFencingRecordRepository,
    AWSRecordError,
)

from app.services.aws_fencing_plan import AWSFencingPlan

from app.services.aws_fencing_receipt import (
    parse_submission_response,
)

from app.services.aws_fencing_journal import (
    assess_aws_journal,
)


@pytest.fixture
def runtime(tmp_path, monkeypatch):

    path = tmp_path / "integration.sqlite3"

    conn = sqlite3.connect(path)
    conn.execute("PRAGMA foreign_keys=ON")

    aws_repo = AWSFencingRecordRepository(conn)

    conn.execute("BEGIN IMMEDIATE")
    aws_repo.install_schema()

    conn.execute("""
        CREATE TABLE synthetic_journal (
            operation_id TEXT NOT NULL,
            revision INTEGER NOT NULL,
            payload TEXT NOT NULL,
            PRIMARY KEY(operation_id, revision)
        )
    """)

    conn.commit()

    journal_repo = RecoveryExecutionJournalRepository(
        connection=conn
    )

    journal = RecoveryExecutionJournalService(
        repository=journal_repo
    )

    now = datetime.now(timezone.utc)

    arn = (
        "arn:aws:eks:ap-northeast-2:123456789012:"
        "nodegroup/example-eks-cluster/test-group/test-id"
    )

    request = FencingRequest(
        event_id="test-event",
        incident_id="test-incident",
        operation_id="test-operation",
        target_id=arn,
        requested_at=now-timedelta(seconds=2),
    )

    attempt_id = "test-attempt"
    lock_time = now-timedelta(seconds=10)

    operation = build_journal_operation(
        request=request,
        attempt_id=attempt_id,
        lock_acquired_at=lock_time,
    )

    plan = AWSFencingPlan(
        operation_id=request.operation_id,
        cluster_arn=(
            "arn:aws:eks:ap-northeast-2:123456789012:"
            "cluster/example-eks-cluster"
        ),
        cluster_created_at=now-timedelta(days=1),
        nodegroup_arn=arn,
        nodegroup_name="test-group",
        original_max_size=2,
        original_instance_ids=("i-test",),
        asg_names=("test-asg",),
        client_request_token="a"*64,
        planned_at=now-timedelta(seconds=1),
    )

    def load_history(operation_id):
        rows = conn.execute("""
            SELECT payload
            FROM synthetic_journal
            WHERE operation_id = ?
            ORDER BY revision
        """, (operation_id,)).fetchall()

        return tuple(
            JournalEntry.model_validate_json(row[0])
            for row in rows
        )

    def insert_entry(entry):
        conn.execute("""
            INSERT INTO synthetic_journal (
                operation_id,
                revision,
                payload
            ) VALUES (?, ?, ?)
        """, (
            entry.operation.operation_id,
            entry.revision,
            entry.model_dump_json(),
        ))

    # Test-only storage and context adapters.
    # Production repository methods are not edited.

    monkeypatch.setattr(
        journal_repo,
        "_load_history",
        load_history,
    )

    monkeypatch.setattr(
        journal_repo,
        "_insert_entry",
        insert_entry,
    )

    monkeypatch.setattr(
        journal_repo,
        "_check_context",
        lambda *args, **kwargs: lock_time,
    )

    monkeypatch.setattr(
        journal_repo,
        "_load_operation",
        lambda *args, **kwargs: (
            operation,
            lock_time,
        ),
    )

    monkeypatch.setattr(
        journal_repo,
        "_check_predecessors",
        lambda *args, **kwargs: None,
    )

    intent = JournalEntry(
        operation=operation,
        status=JournalStatus.INTENT_RECORDED,
        revision=0,
        recorded_at=now-timedelta(seconds=1),
        reason="Synthetic execution intent",
    )

    conn.execute("BEGIN IMMEDIATE")
    insert_entry(intent)
    aws_repo.save_plan(
        request=request,
        plan=plan,
    )
    conn.commit()

    try:
        yield {
            "path": path,
            "conn": conn,
            "aws_repo": aws_repo,
            "journal_repo": journal_repo,
            "journal": journal,
            "request": request,
            "plan": plan,
            "attempt_id": attempt_id,
            "lock_acquired_at": lock_time,
        }
    finally:
        conn.close()


def journal_args(runtime):
    return {
        key: runtime[key]
        for key in (
            "request",
            "attempt_id",
            "lock_acquired_at",
        )
    }


def dispatch(runtime):
    entry = runtime["journal"].record_dispatching(
        **journal_args(runtime)
    )

    assert entry.status is JournalStatus.DISPATCHING
    assert entry.revision == 1

    return entry


def fake_executor(runtime, entry, response=None):

    if response is None:
        response = {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
            "update": {
                "id": str(uuid4()),
                "type": "ConfigUpdate",
                "status": "InProgress",
                "errors": [],
            },
        }

    return parse_submission_response(
        request=runtime["request"],
        plan=runtime["plan"],
        response=response,
        dispatch_recorded_at=entry.recorded_at,
    )


def save_receipt(runtime, receipt):
    conn = runtime["conn"]

    conn.execute("BEGIN IMMEDIATE")

    try:
        runtime["aws_repo"].record_receipt(
            receipt=receipt
        )
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def save_result(runtime, receipt):
    return runtime["journal"].record_result(
        **journal_args(runtime),
        result=receipt.result,
        expected_executor="aws:eks-fencing",
        execution_evidence_reference=(
            receipt.evidence_reference
        ),
    )


def current_record(runtime):
    return runtime["aws_repo"].load(
        operation_id=runtime["request"].operation_id
    )


def latest(runtime):
    return runtime["journal_repo"].get_latest(
        runtime["request"].operation_id
    )


def test_complete_submission_flow(runtime):
    entry = dispatch(runtime)
    receipt = fake_executor(runtime, entry)

    save_receipt(runtime, receipt)
    result = save_result(runtime, receipt)

    assert result.status is (
        JournalStatus.RESULT_RECORDED
    )

    assert result.revision == 2

    assert result.execution_evidence_reference == (
        receipt.evidence_reference
    )

    decision = assess_aws_journal(
        record=current_record(runtime),
        journal=latest(runtime),
    )

    assert decision.polling_candidate
    assert not decision.retry_authorized
    assert not decision.promotion_authorized
    assert not decision.lock_release_authorized


def test_interrupted_before_receipt(runtime):
    dispatch(runtime)

    decision = assess_aws_journal(
        record=current_record(runtime),
        journal=latest(runtime),
    )

    assert decision.reason == (
        "DISPATCH_OUTCOME_UNKNOWN"
    )

    assert not decision.retry_authorized
    assert not decision.polling_candidate


def test_interrupted_before_journal_result(runtime):
    entry = dispatch(runtime)
    receipt = fake_executor(runtime, entry)

    save_receipt(runtime, receipt)

    decision = assess_aws_journal(
        record=current_record(runtime),
        journal=latest(runtime),
    )

    assert decision.journal_repair_candidate
    assert not decision.retry_authorized
    assert not decision.polling_candidate


def test_database_reopen(runtime):
    entry = dispatch(runtime)
    receipt = fake_executor(runtime, entry)

    save_receipt(runtime, receipt)
    save_result(runtime, receipt)

    with closing(
        sqlite3.connect(runtime["path"])
    ) as reopened:

        record = AWSFencingRecordRepository(
            reopened
        ).load(
            operation_id=runtime["request"].operation_id
        )

        row = reopened.execute("""
            SELECT payload
            FROM synthetic_journal
            ORDER BY revision DESC
            LIMIT 1
        """).fetchone()

        journal = JournalEntry.model_validate_json(
            row[0]
        )

        decision = assess_aws_journal(
            record=record,
            journal=journal,
        )

        assert record["update_id"] == receipt.update_id
        assert decision.polling_candidate
        assert not decision.retry_authorized


def test_duplicate_dispatch(runtime):
    dispatch(runtime)

    from app.services.recovery_execution_journal import (
        JournalServiceError,
    )

    with pytest.raises(JournalServiceError):
        dispatch(runtime)

    assert latest(runtime).revision == 1


def test_duplicate_receipt(runtime):
    entry = dispatch(runtime)
    receipt = fake_executor(runtime, entry)

    save_receipt(runtime, receipt)

    with pytest.raises(AWSRecordError):
        save_receipt(runtime, receipt)

    assert current_record(runtime)["update_id"] == (
        receipt.update_id
    )


def test_duplicate_journal_result(runtime):
    entry = dispatch(runtime)
    receipt = fake_executor(runtime, entry)

    save_receipt(runtime, receipt)
    save_result(runtime, receipt)

    from app.services.recovery_execution_journal import (
        JournalServiceError,
    )

    with pytest.raises(JournalServiceError):
        save_result(runtime, receipt)

    assert latest(runtime).revision == 2


def test_receipt_transaction_rollback(runtime):
    entry = dispatch(runtime)
    receipt = fake_executor(runtime, entry)

    conn = runtime["conn"]

    conn.execute("BEGIN IMMEDIATE")

    runtime["aws_repo"].record_receipt(
        receipt=receipt
    )

    conn.rollback()

    assert current_record(runtime)["state"] == (
        "PREPARED"
    )

    decision = assess_aws_journal(
        record=current_record(runtime),
        journal=latest(runtime),
    )

    assert not decision.retry_authorized
    assert not decision.polling_candidate


def test_journal_write_failure(runtime, monkeypatch):
    entry = dispatch(runtime)
    receipt = fake_executor(runtime, entry)

    save_receipt(runtime, receipt)

    def fail(entry):
        raise RuntimeError("Synthetic journal failure")

    monkeypatch.setattr(
        runtime["journal_repo"],
        "_insert_entry",
        fail,
    )

    with pytest.raises(
        RuntimeError,
        match="Synthetic journal failure",
    ):
        save_result(runtime, receipt)

    assert not runtime["conn"].in_transaction

    assert latest(runtime).status is (
        JournalStatus.DISPATCHING
    )

    decision = assess_aws_journal(
        record=current_record(runtime),
        journal=latest(runtime),
    )

    assert decision.journal_repair_candidate
    assert not decision.retry_authorized


def test_unknown_response(runtime):
    entry = dispatch(runtime)

    receipt = fake_executor(
        runtime,
        entry,
        response={},
    )

    save_receipt(runtime, receipt)

    assert receipt.reconcile_required

    decision = assess_aws_journal(
        record=current_record(runtime),
        journal=latest(runtime),
    )

    assert decision.reason == (
        "AWS_RECONCILIATION_REQUIRED"
    )

    assert not decision.polling_candidate
    assert not decision.retry_authorized


def test_database_integrity(runtime):
    entry = dispatch(runtime)
    receipt = fake_executor(runtime, entry)

    save_receipt(runtime, receipt)
    save_result(runtime, receipt)

    assert runtime["conn"].execute(
        "PRAGMA integrity_check"
    ).fetchone() == ("ok",)

    assert runtime["conn"].execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []
