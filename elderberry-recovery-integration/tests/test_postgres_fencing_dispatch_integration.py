from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.core.recovery_execution_authorization import (
    RecoveryExecutionAuthorization,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.postgres_fencing_dispatch_trust import (
    FencingDispatchTrustError,
    FencingDispatchTrustValidator,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from test_postgres_fencing_dispatch_trust import (
    dispatch_context,
    worker_context,
    tmp_path,
    integrated_context,
    atomic_context,
    observations,
    validate,
    assert_unchanged,
    snapshot,
    assert_lock,
)


@pytest.fixture
def durable_dispatch(dispatch_context):
    data = dispatch_context

    prepared = data["prepared"]
    request = prepared["request"]
    stage = prepared["stage_service"]
    intent = prepared["intent"]

    evidence = validate(data)

    authorization = RecoveryExecutionAuthorization(
        process_lock=data["lock"],
        repository=stage._repository,
        attempt_id=intent.operation.attempt_id,
        lock_acquired_at=(
            intent.operation.lock_acquired_at
        ),
    )

    dispatch = authorization.consume_dispatch_eligibility(
        request=request,
    )

    assert dispatch.status is JournalStatus.DISPATCHING
    assert dispatch.revision == 1
    assert dispatch.operation == intent.operation

    stage.assert_dispatch_context(
        request=request,
        dispatch=dispatch,
    )

    assert stage._repository.get_history(
        request.operation_id
    ) == (intent, dispatch)

    assert data["trust"].load(
        fencing_operation_id=request.operation_id,
    ) == evidence

    assert_lock(data)

    data.update(
        dispatch=dispatch,
        authorization=authorization,
        original_evidence=evidence,
    )

    return data


def validate_dispatch(data, **changes):
    arguments = {
        "expected_status": JournalStatus.DISPATCHING,
    }

    arguments.update(changes)

    return validate(data, **arguments)


def test_valid_dispatching_trust(durable_dispatch):
    data = durable_dispatch
    before = snapshot(data)

    assert validate_dispatch(data) == (
        data["original_evidence"]
    )

    assert_unchanged(data, before)


def test_dispatching_cannot_be_validated_as_intent(
    durable_dispatch,
):
    data = durable_dispatch
    before = snapshot(data)

    with pytest.raises(FencingDispatchTrustError):
        validate(data)

    assert_unchanged(data, before)


def test_dispatching_validator_recreation(
    durable_dispatch,
):
    data = durable_dispatch
    before = snapshot(data)

    data["validator"] = FencingDispatchTrustValidator(
        connection=data["connection"],
        process_lock=data["lock"],
    )

    assert validate_dispatch(data) == (
        data["original_evidence"]
    )

    assert_unchanged(data, before)


def test_dispatching_duplicate_eligibility_blocked(
    durable_dispatch,
):
    data = durable_dispatch
    before = snapshot(data)

    with pytest.raises(Exception):
        data["authorization"].consume_dispatch_eligibility(
            request=data["prepared"]["request"],
        )

    assert_unchanged(data, before)


@pytest.mark.parametrize("flag", [
    "ELDERBERRY_AUTO_RECOVERY_ENABLED",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED",
])
def test_dispatching_policy_disabled(
    durable_dispatch,
    monkeypatch,
    flag,
):
    data = durable_dispatch
    before = snapshot(data)

    monkeypatch.setenv(flag, "false")

    with pytest.raises(
        FencingDispatchTrustError,
        match="policy blocked",
    ):
        validate_dispatch(data)

    assert_unchanged(data, before)


def test_dispatching_missing_trust(
    durable_dispatch,
    monkeypatch,
):
    data = durable_dispatch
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
        validate_dispatch(data)

    assert_unchanged(data, before)


def test_dispatching_trust_expiration(
    durable_dispatch,
    monkeypatch,
):
    from app.services import (
        postgres_fencing_dispatch_trust as module,
    )

    data = durable_dispatch
    before = snapshot(data)

    future = (
        data["original_evidence"].observed_at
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
        validate_dispatch(data)

    assert_unchanged(data, before)


def test_dispatching_trust_changed(
    durable_dispatch,
    monkeypatch,
):
    data = durable_dispatch
    before = snapshot(data)

    original = data["original_evidence"]

    changed = replace(
        original,
        system_identifier=(
            "123456789"
            if original.system_identifier != "123456789"
            else "987654321"
        ),
    )

    values = iter((original, changed))

    monkeypatch.setattr(
        PostgresTrustRepository,
        "load",
        lambda *args, **kwargs: next(values),
    )

    with pytest.raises(
        FencingDispatchTrustError,
        match="evidence changed",
    ):
        validate_dispatch(data)

    assert_unchanged(data, before)


def test_dispatching_interruption_blocks_validation(
    durable_dispatch,
):
    data = durable_dispatch

    prepared = data["prepared"]
    request = prepared["request"]
    stage = prepared["stage_service"]

    stage.interrupt_stage(
        request=request,
        reason="ISOLATED_DISPATCH_TRUST_REVIEW_REQUIRED",
    )

    history = stage._repository.get_history(
        request.operation_id
    )

    assert history[-1].status is JournalStatus.HOLD

    assert [
        entry.status for entry in history
    ] == [
        JournalStatus.INTENT_RECORDED,
        JournalStatus.DISPATCHING,
        JournalStatus.RECONCILE_REQUIRED,
        JournalStatus.HOLD,
    ]

    assert data["trust"].load(
        fencing_operation_id=request.operation_id,
    ) == data["original_evidence"]

    before = snapshot(data)

    with pytest.raises(FencingDispatchTrustError):
        validate_dispatch(data)

    assert_unchanged(data, before)

    row = data["connection"].execute(
        """
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (request.event_id,),
    ).fetchone()

    assert row[0] == "HOLD"


def test_validation_does_not_consume_eligibility(
    durable_dispatch,
):
    data = durable_dispatch
    before = snapshot(data)

    first = validate_dispatch(data)
    second = validate_dispatch(data)

    assert first == second
    assert first == data["original_evidence"]

    assert_unchanged(data, before)

    history = (
        data["prepared"]["stage_service"]
        ._repository.get_history(
            data["prepared"]["request"].operation_id
        )
    )

    assert len(history) == 2
    assert history[-1] == data["dispatch"]
