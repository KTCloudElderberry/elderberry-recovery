from datetime import datetime, timedelta, timezone
from uuid import uuid4
import json
import hashlib

import pytest

from test_durable_stage_evidence_atomicity import (
    context,
)

from test_aws_fencing_journal_freshness import (
    journal_context,
)

from app.db.aws_submission_guard import (
    AWSSubmissionGuard,
)

from app.db.aws_fencing_record_repository import (
    AWSFencingRecordRepository,
)

from app.db.aws_polling_repository import (
    AWSPollingRepository,
)

from app.services.aws_fencing_polling import (
    AWSFencingPollingDecision,
)

from app.services.aws_durable_fencing_evidence import (
    assess_durable_fencing_evidence,
)


def canonical(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


@pytest.fixture
def durable_context(journal_context):

    ctx = journal_context

    connection = ctx["connection"]
    repository = ctx["journal_repository"]
    operation_id = ctx["operation_id"]

    latest = repository.get_latest(operation_id)

    history = repository.get_history(operation_id)

    assert len(history) == 3
    assert latest.revision == 2

    # Reuse the original journal request contract.
    from app.models.primary_fencing import (
        FencingRequest,
        FencingExecutionResult,
    )

    operation = latest.operation

    request = FencingRequest(
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        operation_id=operation_id,
        target_id="synthetic-nodegroup",
        requested_at=operation.requested_at,
    )

    execution = FencingExecutionResult(
        request=request,
        status="REQUESTED",
        executor="aws:eks-fencing",
        completed_at=latest.execution_completed_at,
        reason="AWS_UPDATE_ACCEPTED_NOT_VERIFIED",
    )

    # A genuine AWS receipt requires a canonical
    # AWS update reference already bound to the journal.
    reference = latest.execution_evidence_reference

    if not reference.startswith("aws:eks:update:"):
        pytest.fail(
            "Existing journal fixture does not contain "
            "an AWS update receipt reference"
        )

    from uuid import UUID

    update_id = reference.removeprefix(
        "aws:eks:update:"
    )

    assert str(UUID(update_id)) == update_id

    receipt = {
        "result": execution.model_dump(mode="json"),
        "update_id": update_id,
        "evidence_reference": reference,
        "reconcile_required": False,
    }

    plan = canonical({
        "operation_id": operation_id,
        "nodegroup_arn": request.target_id,
    })

    dispatched_at = history[1].recorded_at

    submitted_at = (
        dispatched_at
        + (
            latest.execution_completed_at
            - dispatched_at
        ) / 2
    )

    receipt_at = (
        latest.execution_completed_at
        + (
            latest.recorded_at
            - latest.execution_completed_at
        ) / 3
    )

    confirmed_at = (
        latest.execution_completed_at
        + (
            latest.recorded_at
            - latest.execution_completed_at
        ) * 2 / 3
    )

    # Initialize the official submission guard schema
    # in the isolated fixture database.
    submission_guard = AWSSubmissionGuard(
        connection=connection,
        process_lock=ctx["lock"],
    )

    submission_guard.install_schema()

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] == 1

    tables = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM main.sqlite_master "
            "WHERE type = 'table'"
        ).fetchall()
    }

    assert {
        "aws_fencing_records",
        "aws_submission_guards",
        "aws_fencing_polling_outcomes",
    }.issubset(tables)

    # Synthetic historical records in isolated DB only.
    connection.execute("BEGIN IMMEDIATE")

    try:
        connection.execute("""
            INSERT INTO main.aws_fencing_records (
                operation_id,
                event_id,
                incident_id,
                request_json,
                plan_json,
                plan_sha256,
                state,
                update_id,
                receipt_json,
                created_at,
                updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            operation_id,
            operation.event_id,
            operation.incident_id,
            canonical(request.model_dump(mode="json")),
            plan,
            hashlib.sha256(plan.encode()).hexdigest(),
            "RECEIPT_RECORDED",
            update_id,
            canonical(receipt),
            operation.requested_at.isoformat(),
            receipt_at.isoformat(),
        ))

        connection.execute("""
            INSERT INTO main.aws_submission_guards (
                operation_id,
                state,
                update_id,
                created_at,
                updated_at
            )
            VALUES (?, ?, ?, ?, ?)
        """, (
            operation_id,
            "RECEIPT_CONFIRMED",
            update_id,
            submitted_at.isoformat(),
            confirmed_at.isoformat(),
        ))

        polling = AWSPollingRepository(connection)

        polling.save(
            operation_id=operation_id,
            decision=AWSFencingPollingDecision(
                reason=(
                    "INDEPENDENT_FENCING_VERIFICATION_REQUIRED"
                ),
                update_id=update_id,
                update_status="Successful",
                attempts=1,
                reconcile_required=False,
                verification_candidate=True,
            ),
        )

        connection.commit()

    except BaseException:
        connection.rollback()
        raise

    return {
        **ctx,
        "update_id": update_id,
    }


def assess(ctx):

    return assess_durable_fencing_evidence(
        connection=ctx["connection"],
        process_lock=ctx["lock"],
        operation_id=ctx["operation_id"],
        observation_checked_at=datetime.now(timezone.utc),
        context_guard=lambda: True,
    )


def assert_no_authority(result):

    for name in (
        "promotion_authorized",
        "retry_authorized",
        "lock_release_authorized",
        "persistent_fence_confirmed",
        "write_block_confirmed",
    ):
        assert getattr(result, name) is False


def test_valid_durable_evidence(durable_context):

    connection = durable_context["connection"]

    before = tuple(connection.iterdump())
    changes = connection.total_changes

    result = assess(durable_context)

    assert result.valid is True, result.reason

    assert result.reason == (
        "AWS_DURABLE_EVIDENCE_VALID"
    )

    assert result.update_id == (
        durable_context["update_id"]
    )

    assert_no_authority(result)

    assert tuple(connection.iterdump()) == before
    assert connection.total_changes == changes
    assert not connection.in_transaction


@pytest.mark.parametrize(
    "table",
    [
        "aws_submission_guards",
        "aws_fencing_polling_outcomes",
    ],
)
def test_missing_durable_record(
    durable_context,
    table,
):
    connection = durable_context["connection"]

    connection.execute(
        f"DELETE FROM main.{table} "
        "WHERE operation_id = ?",
        (durable_context["operation_id"],),
    )

    connection.commit()

    result = assess(durable_context)

    assert result.valid is False
    assert_no_authority(result)


@pytest.mark.parametrize(
    "table,column",
    [
        ("aws_submission_guards", "created_at"),
        ("aws_submission_guards", "updated_at"),
        ("aws_fencing_records", "updated_at"),
        ("aws_fencing_polling_outcomes", "recorded_at"),
    ],
)
def test_future_durable_timestamp(
    durable_context,
    table,
    column,
):
    connection = durable_context["connection"]

    future = (
        datetime.now(timezone.utc)
        + timedelta(minutes=10)
    ).isoformat()

    connection.execute(
        f"UPDATE main.{table} "
        f"SET {column} = ? "
        "WHERE operation_id = ?",
        (
            future,
            durable_context["operation_id"],
        ),
    )

    connection.commit()

    result = assess(durable_context)

    assert result.valid is False
    assert_no_authority(result)


def test_submission_update_identity_mismatch(
    durable_context,
):
    connection = durable_context["connection"]

    connection.execute("""
        UPDATE main.aws_submission_guards
        SET update_id = ?
        WHERE operation_id = ?
    """, (
        str(uuid4()),
        durable_context["operation_id"],
    ))

    connection.commit()

    result = assess(durable_context)

    assert result.valid is False
    assert_no_authority(result)


def test_polling_integrity_mismatch(
    durable_context,
):
    connection = durable_context["connection"]

    connection.execute("""
        UPDATE main.aws_fencing_polling_outcomes
        SET outcome_sha256 = ?
        WHERE operation_id = ?
    """, (
        "0" * 64,
        durable_context["operation_id"],
    ))

    connection.commit()

    result = assess(durable_context)

    assert result.valid is False
    assert_no_authority(result)


def test_valid_evidence_database_integrity(
    durable_context,
):
    connection = durable_context["connection"]

    result = assess(durable_context)

    assert result.valid is True, result.reason

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    assert not connection.in_transaction

    assert_no_authority(result)
