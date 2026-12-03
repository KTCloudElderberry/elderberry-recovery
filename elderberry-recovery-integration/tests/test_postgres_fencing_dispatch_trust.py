from dataclasses import replace
from datetime import timedelta

import pytest

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.postgres_fencing_dispatch_trust import (
    FencingDispatchTrustValidator,
    FencingDispatchTrustError,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from test_postgres_worker_prefencing_behavior import (
    worker_context,
    tmp_path,
    integrated_context,
    atomic_context,
    observations,
    run_worker,
    assert_intent,
    assert_lock,
    snapshot,
)


@pytest.fixture
def dispatch_context(worker_context):
    data = worker_context

    prepared = run_worker(data)

    assert_intent(data, prepared)

    validator = FencingDispatchTrustValidator(
        connection=data["connection"],
        process_lock=data["lock"],
    )

    data.update(
        prepared=prepared,
        validator=validator,
    )

    return data


def validate(data, **changes):
    prepared = data["prepared"]

    arguments = {
        "request": prepared["request"],
        "stage_service": prepared["stage_service"],
        "expected_status": JournalStatus.INTENT_RECORDED,
    }

    arguments.update(changes)

    return data["validator"].validate(**arguments)


def assert_unchanged(data, before):
    assert snapshot(data) == before
    assert_lock(data)


def test_valid_durable_trust(dispatch_context):
    data = dispatch_context

    before = snapshot(data)

    evidence = validate(data)

    request = data["prepared"]["request"]

    assert evidence.fencing_operation_id == (
        request.operation_id
    )

    assert evidence == data["trust"].load(
        fencing_operation_id=request.operation_id,
    )

    assert_unchanged(data, before)


@pytest.mark.parametrize("flag", [
    "ELDERBERRY_AUTO_RECOVERY_ENABLED",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED",
])
def test_disabled_policy(
    dispatch_context,
    monkeypatch,
    flag,
):
    data = dispatch_context
    before = snapshot(data)

    monkeypatch.setenv(flag, "false")

    with pytest.raises(
        FencingDispatchTrustError,
        match="policy blocked",
    ):
        validate(data)

    assert_unchanged(data, before)


@pytest.mark.parametrize("status", [
    JournalStatus.DISPATCHING,
    JournalStatus.RESULT_RECORDED,
    JournalStatus.VERIFIED,
    JournalStatus.HOLD,
])
def test_wrong_journal_status(
    dispatch_context,
    status,
):
    data = dispatch_context
    before = snapshot(data)

    with pytest.raises(FencingDispatchTrustError):
        validate(data, expected_status=status)

    assert_unchanged(data, before)


def test_missing_trust(
    dispatch_context,
    monkeypatch,
):
    data = dispatch_context
    before = snapshot(data)

    def unavailable(*args, **kwargs):
        raise PermissionError(
            "Durable PostgreSQL trust evidence required"
        )

    monkeypatch.setattr(
        PostgresTrustRepository,
        "load",
        unavailable,
    )

    with pytest.raises(
        PermissionError,
        match="trust evidence required",
    ):
        validate(data)

    assert_unchanged(data, before)


@pytest.mark.parametrize("field", [
    "event_id",
    "incident_id",
    "attempt_id",
    "fencing_operation_id",
])
def test_mismatched_trust_identity(
    dispatch_context,
    monkeypatch,
    field,
):
    data = dispatch_context
    before = snapshot(data)

    original = validate(data)

    altered = replace(
        original,
        **{field: "isolated-mismatched-identity"},
    )

    monkeypatch.setattr(
        PostgresTrustRepository,
        "load",
        lambda *args, **kwargs: altered,
    )

    with pytest.raises(
        FencingDispatchTrustError,
        match="identity mismatch",
    ):
        validate(data)

    assert_unchanged(data, before)


def test_expired_observation(
    dispatch_context,
    monkeypatch,
):
    from app.services import (
        postgres_fencing_dispatch_trust as module,
    )

    data = dispatch_context
    before = snapshot(data)

    original = validate(data)

    from datetime import datetime, timezone

    future = (
        original.observed_at
        + timedelta(seconds=31)
    )

    class TestClock(datetime):

        @classmethod
        def now(cls, tz=None):
            assert tz is timezone.utc
            return future

    monkeypatch.setattr(
        module,
        "datetime",
        TestClock,
    )

    with pytest.raises(
        FencingDispatchTrustError,
        match="evidence expired",
    ):
        validate(data)

    assert_unchanged(data, before)


def test_changed_trust_readback(
    dispatch_context,
    monkeypatch,
):
    data = dispatch_context
    before = snapshot(data)

    evidence = validate(data)

    changed = replace(
        evidence,
        system_identifier="987654321",
    )

    values = iter((evidence, changed))

    monkeypatch.setattr(
        PostgresTrustRepository,
        "load",
        lambda *args, **kwargs: next(values),
    )

    with pytest.raises(
        FencingDispatchTrustError,
        match="evidence changed",
    ):
        validate(data)

    assert_unchanged(data, before)


def test_active_transaction_blocked(
    dispatch_context,
):
    data = dispatch_context
    before = snapshot(data)

    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            RuntimeError,
            match="Idle connection required",
        ):
            validate(data)
    finally:
        connection.rollback()

    assert_unchanged(data, before)


def test_invalid_stage_service(
    dispatch_context,
):
    data = dispatch_context
    before = snapshot(data)

    with pytest.raises(
        TypeError,
        match="Invalid stage service",
    ):
        validate(data, stage_service=object())

    assert_unchanged(data, before)
