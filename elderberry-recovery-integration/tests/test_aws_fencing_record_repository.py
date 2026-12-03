import sqlite3

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.models.primary_fencing import FencingRequest
from app.services.aws_fencing_plan import AWSFencingPlan
from app.services.aws_fencing_receipt import (
    parse_submission_response,
)
from app.db.aws_fencing_record_repository import (
    AWSFencingRecordRepository,
    AWSRecordError,
)


@pytest.fixture
def storage(tmp_path):
    path = tmp_path / "aws-test.sqlite3"
    conn = sqlite3.connect(path)

    repo = AWSFencingRecordRepository(conn)

    conn.execute("BEGIN IMMEDIATE")
    repo.install_schema()
    conn.commit()

    try:
        yield path, conn, repo
    finally:
        conn.close()


@pytest.fixture
def context():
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

    return request, plan, response, now


def prepare(storage, context):
    _, conn, repo = storage
    request, plan, _, _ = context

    conn.execute("BEGIN IMMEDIATE")
    repo.save_plan(request=request, plan=plan)
    conn.commit()


def receipt(context):
    request, plan, response, now = context

    return parse_submission_response(
        request=request,
        plan=plan,
        response=response,
        dispatch_recorded_at=now,
    )


def test_schema_requires_transaction(storage):
    _, _, repo = storage

    with pytest.raises(AWSRecordError):
        repo.install_schema()


def test_plan_requires_transaction(storage, context):
    _, _, repo = storage
    request, plan, _, _ = context

    with pytest.raises(AWSRecordError):
        repo.save_plan(request=request, plan=plan)


def test_plan_persistence(storage, context):
    prepare(storage, context)

    path, _, _ = storage

    with sqlite3.connect(path) as reopened:
        data = AWSFencingRecordRepository(
            reopened
        ).load(operation_id="test-operation")

        assert data["state"] == "PREPARED"
        assert data["plan"]["original_instance_ids"] == [
            "i-test"
        ]
        assert data["plan"]["asg_names"] == ["test-asg"]
        assert data["plan"]["client_request_token"] == (
            "a"*64
        )
        assert not data["dispatch_authorized"]
        assert not data["retry_authorized"]


def test_receipt_persistence(storage, context):
    prepare(storage, context)

    path, conn, repo = storage
    result = receipt(context)

    conn.execute("BEGIN IMMEDIATE")
    repo.record_receipt(receipt=result)
    conn.commit()

    with sqlite3.connect(path) as reopened:
        data = AWSFencingRecordRepository(
            reopened
        ).load(operation_id="test-operation")

        assert data["state"] == "RECEIPT_RECORDED"
        assert data["update_id"] == result.update_id
        assert data["receipt"]["evidence_reference"] == (
            result.evidence_reference
        )
        assert not data["promotion_authorized"]
        assert not data["lock_release_authorized"]


def test_duplicate_plan(storage, context):
    prepare(storage, context)

    _, conn, repo = storage
    request, plan, _, _ = context

    conn.execute("BEGIN IMMEDIATE")

    with pytest.raises(AWSRecordError):
        repo.save_plan(request=request, plan=plan)

    conn.rollback()


def test_duplicate_receipt(storage, context):
    prepare(storage, context)

    _, conn, repo = storage
    result = receipt(context)

    conn.execute("BEGIN IMMEDIATE")
    repo.record_receipt(receipt=result)
    conn.commit()

    conn.execute("BEGIN IMMEDIATE")

    with pytest.raises(AWSRecordError):
        repo.record_receipt(receipt=result)

    conn.rollback()


def test_receipt_rollback(storage, context):
    prepare(storage, context)

    _, conn, repo = storage

    conn.execute("BEGIN IMMEDIATE")
    repo.record_receipt(receipt=receipt(context))
    conn.rollback()

    data = repo.load(operation_id="test-operation")

    assert data["state"] == "PREPARED"
    assert data["update_id"] is None


def test_unknown_response(storage, context):
    prepare(storage, context)

    _, conn, repo = storage
    request, plan, _, now = context

    result = parse_submission_response(
        request=request,
        plan=plan,
        response=None,
        dispatch_recorded_at=now,
    )

    conn.execute("BEGIN IMMEDIATE")
    repo.record_receipt(receipt=result)
    conn.commit()

    data = repo.load(operation_id="test-operation")

    assert data["state"] == "RECONCILE_REQUIRED"
    assert data["update_id"] is None
    assert not data["retry_authorized"]


def test_plan_mismatch(storage, context):
    _, conn, repo = storage
    request, plan, _, _ = context

    plan = replace(plan, operation_id="different")

    conn.execute("BEGIN IMMEDIATE")

    with pytest.raises(AWSRecordError):
        repo.save_plan(request=request, plan=plan)

    conn.rollback()


def test_receipt_reference_mismatch(storage, context):
    prepare(storage, context)

    _, conn, repo = storage

    result = replace(
        receipt(context),
        evidence_reference="invalid",
    )

    conn.execute("BEGIN IMMEDIATE")

    with pytest.raises(AWSRecordError):
        repo.record_receipt(receipt=result)

    conn.rollback()


def test_corrupt_plan_rejected(storage, context):
    prepare(storage, context)

    _, conn, repo = storage

    conn.execute("""
        UPDATE aws_fencing_records
        SET plan_json = '{}'
    """)
    conn.commit()

    with pytest.raises(
        AWSRecordError,
        match="PLAN_INTEGRITY_FAILURE",
    ):
        repo.load(operation_id="test-operation")


def test_missing_record(storage):
    _, _, repo = storage

    with pytest.raises(AWSRecordError):
        repo.load(operation_id="missing")


def test_integrity(storage, context):
    prepare(storage, context)

    _, conn, _ = storage

    assert conn.execute(
        "PRAGMA integrity_check"
    ).fetchone() == ("ok",)
