from datetime import datetime, timezone
from uuid import uuid4

import pytest

from test_durable_stage_evidence_atomicity import (
    context,
)

from test_aws_fencing_journal_freshness import (
    journal_context,
)

from app.services.aws_durable_fencing_evidence import (
    AWSDurableEvidenceDecision,
    assess_durable_fencing_evidence,
)


def assess(ctx, **overrides):

    arguments = {
        "connection": ctx["connection"],
        "process_lock": ctx["lock"],
        "operation_id": ctx["operation_id"],
        "observation_checked_at": (
            datetime.now(timezone.utc)
        ),
        "context_guard": lambda: True,
    }

    arguments.update(overrides)

    return assess_durable_fencing_evidence(
        **arguments
    )


def assert_no_authority(decision):

    for attribute in (
        "promotion_authorized",
        "retry_authorized",
        "lock_release_authorized",
        "persistent_fence_confirmed",
        "write_block_confirmed",
    ):
        assert getattr(decision, attribute) is False


def test_journal_alone_is_insufficient(
    journal_context,
):
    connection = journal_context["connection"]

    before = tuple(connection.iterdump())
    changes = connection.total_changes

    result = assess(journal_context)

    assert result.valid is False
    assert result.update_id is None

    assert_no_authority(result)

    assert tuple(connection.iterdump()) == before
    assert connection.total_changes == changes
    assert not connection.in_transaction


def test_unknown_operation(journal_context):

    result = assess(
        journal_context,
        operation_id=str(uuid4()),
    )

    assert result.valid is False
    assert result.update_id is None

    assert_no_authority(result)


@pytest.mark.parametrize(
    "operation_id",
    [
        None,
        "",
        "invalid",
        123,
        "00000000-0000-0000-0000-000000000000",
    ],
)
def test_invalid_operation(
    journal_context,
    operation_id,
):
    with pytest.raises(ValueError):
        assess(
            journal_context,
            operation_id=operation_id,
        )


def test_context_guard_rejected(
    journal_context,
):
    with pytest.raises(
        RuntimeError,
        match="Recovery context changed",
    ):
        assess(
            journal_context,
            context_guard=lambda: False,
        )


def test_missing_context_guard(
    journal_context,
):
    with pytest.raises(
        ValueError,
        match="Missing recovery context guard",
    ):
        assess(
            journal_context,
            context_guard=None,
        )


def test_invalid_process_lock(
    journal_context,
):
    with pytest.raises(
        ValueError,
        match="Invalid process lock",
    ):
        assess(
            journal_context,
            process_lock=None,
        )


def test_invalid_connection(
    journal_context,
):
    with pytest.raises(
        ValueError,
        match="Invalid database connection",
    ):
        assess(
            journal_context,
            connection=None,
        )


def test_foreign_keys_required(
    journal_context,
):
    connection = journal_context["connection"]

    connection.execute("PRAGMA foreign_keys=OFF")

    try:
        with pytest.raises(
            RuntimeError,
            match="Foreign keys required",
        ):
            assess(journal_context)
    finally:
        connection.execute("PRAGMA foreign_keys=ON")


def test_active_transaction_rejected(
    journal_context,
):
    connection = journal_context["connection"]

    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match="Unexpected transaction",
        ):
            assess(journal_context)
    finally:
        connection.rollback()


@pytest.mark.parametrize("valid", [True, False])
def test_decision_authority_boundary(valid):

    decision = AWSDurableEvidenceDecision(
        valid=valid,
        reason="SYNTHETIC",
        update_id=str(uuid4()),
    )

    assert_no_authority(decision)


def test_database_integrity_preserved(
    journal_context,
):
    connection = journal_context["connection"]

    before = tuple(connection.iterdump())

    result = assess(journal_context)

    assert result.valid is False

    assert tuple(connection.iterdump()) == before

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    assert not connection.in_transaction
