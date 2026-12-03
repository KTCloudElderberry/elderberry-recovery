from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from test_durable_stage_evidence_atomicity import (
    context,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.services.aws_fencing_journal_freshness import (
    assess_journal_fencing_freshness,
)


@pytest.fixture
def journal_context(context):
    journal = context["journal"]

    if type(journal) is RecoveryExecutionJournalRepository:
        repository = journal
    else:
        repository = journal._repository

    assert type(repository) is (
        RecoveryExecutionJournalRepository
    )

    assert repository._connection is context["connection"]

    return {
        **context,
        "journal_repository": repository,
    }


def collect(ctx, **overrides):

    params = {
        "journal_repository": ctx["journal_repository"],
        "process_lock": ctx["lock"],
        "operation_id": ctx["operation_id"],
        "observation_checked_at": (
            datetime.now(timezone.utc)
        ),
        "context_guard": lambda: True,
    }

    params.update(overrides)

    return assess_journal_fencing_freshness(
        **params
    )


def assert_no_authority(result):

    assert result.promotion_authorized is False
    assert result.persistent_fence_confirmed is False
    assert result.write_block_confirmed is False
    assert result.lock_release_authorized is False
    assert result.retry_authorized is False


def test_real_journal_freshness(journal_context):
    context = journal_context

    before = context["journal_repository"].get_latest(
        context["operation_id"]
    )

    assert before.status.value == "RESULT_RECORDED"
    assert before.revision == 2

    result = collect(context)

    assert result.valid is True, result.reason
    assert result.reason == "ASYNC_CHRONOLOGY_VALID"

    assert_no_authority(result)

    after = context["journal_repository"].get_latest(
        context["operation_id"]
    )

    assert after == before
    assert not context["connection"].in_transaction

    context["assert_rollback"]()


def test_unknown_operation(journal_context):
    context = journal_context

    result = collect(
        context,
        operation_id=str(uuid4()),
    )

    assert result.valid is False
    assert_no_authority(result)


@pytest.mark.parametrize(
    "seconds",
    [-31, -300, 1, 30],
)
def test_invalid_observation_time(journal_context, seconds):
    context = journal_context

    result = collect(
        context,
        observation_checked_at=(
            datetime.now(timezone.utc)
            + timedelta(seconds=seconds)
        ),
    )

    assert result.valid is False
    assert_no_authority(result)


def test_observation_predates_execution(journal_context):
    context = journal_context

    latest = context["journal_repository"].get_latest(
        context["operation_id"]
    )

    result = collect(
        context,
        observation_checked_at=(
            latest.execution_completed_at
            - timedelta(microseconds=1)
        ),
    )

    assert result.valid is False
    assert_no_authority(result)


def test_context_guard_rejected(journal_context):
    context = journal_context

    with pytest.raises(
        RuntimeError,
        match="Recovery context changed",
    ):
        collect(
            context,
            context_guard=lambda: False,
        )


def test_foreign_keys_disabled(journal_context):
    context = journal_context

    connection = context["connection"]

    connection.execute("PRAGMA foreign_keys=OFF")

    try:
        with pytest.raises(
            RuntimeError,
            match="Foreign keys required",
        ):
            collect(context)

    finally:
        connection.execute(
            "PRAGMA foreign_keys=ON"
        )


def test_active_transaction_rejected(journal_context):
    context = journal_context

    connection = context["connection"]

    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match="Unexpected transaction",
        ):
            collect(context)

    finally:
        connection.rollback()


def test_context_change_during_read(journal_context):
    context = journal_context

    calls = 0

    def guard():
        nonlocal calls
        calls += 1
        return calls < 3

    with pytest.raises(
        RuntimeError,
        match="Recovery context changed",
    ):
        collect(
            context,
            context_guard=guard,
        )

    assert calls >= 3


def test_no_database_changes(journal_context):
    context = journal_context

    connection = context["connection"]

    before = tuple(connection.iterdump())

    changes_before = connection.total_changes

    result = collect(context)

    assert result.valid is True, result.reason

    assert tuple(connection.iterdump()) == before
    assert connection.total_changes == changes_before

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert not connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall()

    assert_no_authority(result)


@pytest.mark.parametrize(
    "elapsed,expected",
    [
        (31, True),
        (60, True),
        (120, True),
        (180, True),
        (280, True),
        (301, False),
        (600, False),
    ],
)
def test_async_journal_elapsed_time(
    journal_context,
    monkeypatch,
    elapsed,
    expected,
):
    from app.services import aws_fencing_freshness

    context = journal_context

    repository = context["journal_repository"]
    connection = context["connection"]

    latest = repository.get_latest(
        context["operation_id"]
    )

    requested_at = latest.operation.requested_at

    simulated_now = (
        requested_at
        + timedelta(seconds=elapsed)
    )

    class ControlledDatetime(datetime):

        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return simulated_now.replace(
                    tzinfo=None
                )
            return simulated_now.astimezone(tz)

    original_assess = (
        aws_fencing_freshness
        .assess_aws_fencing_freshness
    )

    def assess_at_controlled_time(**kwargs):
        assert "now" not in kwargs

        return original_assess(
            **kwargs,
            now=ControlledDatetime.now(
                timezone.utc
            ),
        )

    from app.services import (
        aws_fencing_journal_freshness
    )

    monkeypatch.setattr(
        aws_fencing_journal_freshness,
        "assess_aws_fencing_freshness",
        assess_at_controlled_time,
    )

    before = tuple(connection.iterdump())

    result = collect(
        context,
        observation_checked_at=(
            simulated_now
            - timedelta(seconds=1)
        ),
    )

    assert result.valid is expected, result.reason

    if expected:
        assert result.reason == (
            "ASYNC_CHRONOLOGY_VALID"
        )
    else:
        assert result.reason == (
            "ASYNC_OPERATION_EXPIRED"
        )

    assert repository.get_latest(
        context["operation_id"]
    ) == latest

    assert tuple(connection.iterdump()) == before
    assert not connection.in_transaction

    assert_no_authority(result)


def test_async_journal_stale_observation(
    journal_context,
    monkeypatch,
):
    from app.services import (
        aws_fencing_journal_freshness,
        aws_fencing_freshness,
    )

    context = journal_context

    latest = context[
        "journal_repository"
    ].get_latest(
        context["operation_id"]
    )

    simulated_now = (
        latest.operation.requested_at
        + timedelta(seconds=180)
    )

    original_assess = (
        aws_fencing_freshness
        .assess_aws_fencing_freshness
    )

    def assess_at_controlled_time(**kwargs):
        return original_assess(
            **kwargs,
            now=simulated_now,
        )

    monkeypatch.setattr(
        aws_fencing_journal_freshness,
        "assess_aws_fencing_freshness",
        assess_at_controlled_time,
    )

    result = collect(
        context,
        observation_checked_at=(
            simulated_now
            - timedelta(seconds=31)
        ),
    )

    assert result.valid is False
    assert result.reason == "OBSERVATION_STALE"

    assert_no_authority(result)
