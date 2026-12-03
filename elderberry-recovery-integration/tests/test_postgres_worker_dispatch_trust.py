from dataclasses import replace
import inspect

import pytest

from app.core.recovery_execution_authorization import (
    RecoveryExecutionAuthorization,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
    AutomaticRecoveryWorkerError,
)

from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)

from app.services.postgres_fencing_dispatch_trust import (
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
    snapshot,
    assert_lock,
)


@pytest.fixture
def enforcement_context(
    dispatch_context,
    monkeypatch,
):
    data = dispatch_context

    prepared = data["prepared"]
    stage = prepared["stage_service"]
    intent = prepared["intent"]

    worker = AutomaticRecoveryWorker(
        connection=data["connection"],
        process_lock=data["lock"],
    )

    authorization = RecoveryExecutionAuthorization(
        process_lock=data["lock"],
        repository=stage._repository,
        attempt_id=intent.operation.attempt_id,
        lock_acquired_at=intent.operation.lock_acquired_at,
    )

    # Resolve the existing isolated safety fixture.
    # Never construct an infrastructure client.
    from app.services.recovery_stage_safety import (
        RecoveryStageSafetyService,
    )

    candidates = []

    def find_safety(mapping, depth=0):
        if depth > 3:
            return

        for value in mapping.values():
            if type(value) is RecoveryStageSafetyService:
                if not any(
                    value is item for item in candidates
                ):
                    candidates.append(value)

            elif type(value) is dict:
                find_safety(value, depth + 1)

    find_safety(data)

    assert len(candidates) == 1, (
        "Expected exactly one isolated safety fixture"
    )

    calls = []

    def isolated_dispatch(
        self,
        *,
        request,
        safety_service,
        authorization,
    ):
        assert self is stage
        assert safety_service is candidates[0]

        calls.append("isolated_dispatch")

        dispatch = (
            authorization.consume_dispatch_eligibility(
                request=request,
            )
        )

        self.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        return object(), dispatch

    monkeypatch.setattr(
        RecoveryStageExecutionService,
        "prepare_mutation_dispatch",
        isolated_dispatch,
    )

    data.update(
        enforcement_worker=worker,
        authorization=authorization,
        enforcement_safety=candidates[0],
        dispatch_calls=calls,
    )

    return data


def execute(data):
    prepared = data["prepared"]

    return data[
        "enforcement_worker"
    ].prepare_fencing_dispatch(
        request=prepared["request"],
        stage_service=prepared["stage_service"],
        safety_service=data["enforcement_safety"],
        authorization=data["authorization"],
    )


def history(data):
    prepared = data["prepared"]

    return prepared[
        "stage_service"
    ]._repository.get_history(
        prepared["request"].operation_id
    )


def assert_held(data, *, dispatched):
    expected = [
        JournalStatus.INTENT_RECORDED,
    ]

    if dispatched:
        expected.extend([
            JournalStatus.DISPATCHING,
            JournalStatus.RECONCILE_REQUIRED,
        ])

    expected.append(JournalStatus.HOLD)

    assert [
        entry.status for entry in history(data)
    ] == expected

    request = data["prepared"]["request"]

    row = data["connection"].execute(
        """
        SELECT status, reason
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (request.event_id,),
    ).fetchone()

    assert row[0] == "HOLD"

    assert row[1] in {
        "AUTOMATIC_FENCING_PREPARATION_INTERRUPTED",
        "AUTOMATIC_EXECUTION_POLICY_BLOCKED",
    }

    assert_lock(data)


def test_valid_trust_before_and_after_dispatch(
    enforcement_context,
):
    data = enforcement_context

    result = execute(data)

    assert result is not None

    _, dispatch = result

    assert dispatch.status is JournalStatus.DISPATCHING
    assert dispatch.revision == 1
    assert len(history(data)) == 2
    assert history(data)[-1] == dispatch

    assert data["dispatch_calls"] == [
        "isolated_dispatch",
    ]

    assert_lock(data)


def test_missing_trust_blocks_dispatch(
    enforcement_context,
    monkeypatch,
):
    data = enforcement_context

    def unavailable(*args, **kwargs):
        raise PermissionError(
            "Durable PostgreSQL trust evidence required"
        )

    monkeypatch.setattr(
        PostgresTrustRepository,
        "load",
        unavailable,
    )

    assert execute(data) is None
    assert data["dispatch_calls"] == []

    assert_held(data, dispatched=False)


@pytest.mark.parametrize("flag", [
    "ELDERBERRY_AUTO_RECOVERY_ENABLED",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED",
])
def test_disabled_policy_blocks_dispatch(
    enforcement_context,
    monkeypatch,
    flag,
):
    data = enforcement_context

    monkeypatch.setenv(flag, "false")

    assert execute(data) is None
    assert data["dispatch_calls"] == []

    assert_held(data, dispatched=False)


def test_trust_failure_after_dispatch(
    enforcement_context,
    monkeypatch,
):
    data = enforcement_context

    original = FencingDispatchTrustValidator.validate

    def validate(self, **kwargs):
        if (
            kwargs["expected_status"]
            is JournalStatus.DISPATCHING
        ):
            raise PermissionError(
                "Injected post-dispatch trust failure"
            )

        return original(self, **kwargs)

    monkeypatch.setattr(
        FencingDispatchTrustValidator,
        "validate",
        validate,
    )

    assert execute(data) is None

    assert data["dispatch_calls"] == [
        "isolated_dispatch",
    ]

    assert_held(data, dispatched=True)


def test_trust_continuity_mismatch(
    enforcement_context,
    monkeypatch,
):
    data = enforcement_context

    original = FencingDispatchTrustValidator.validate

    def validate(self, **kwargs):
        evidence = original(self, **kwargs)

        if (
            kwargs["expected_status"]
            is JournalStatus.DISPATCHING
        ):
            return replace(
                evidence,
                system_identifier=(
                    "123456789"
                    if evidence.system_identifier
                        != "123456789"
                    else "987654321"
                ),
            )

        return evidence

    monkeypatch.setattr(
        FencingDispatchTrustValidator,
        "validate",
        validate,
    )

    assert execute(data) is None

    assert data["dispatch_calls"] == [
        "isolated_dispatch",
    ]

    assert_held(data, dispatched=True)


def test_duplicate_dispatch_blocked(
    enforcement_context,
):
    data = enforcement_context

    assert execute(data) is not None

    before = snapshot(data)

    with pytest.raises(
        AutomaticRecoveryWorkerError,
        match="Fresh fencing intent required",
    ):
        execute(data)

    assert snapshot(data) == before

    assert data["dispatch_calls"] == [
        "isolated_dispatch",
    ]

    assert_lock(data)


def test_hold_cannot_retry(
    enforcement_context,
    monkeypatch,
):
    data = enforcement_context

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "false",
    )

    assert execute(data) is None

    assert_held(data, dispatched=False)

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    before = snapshot(data)

    with pytest.raises(
        AutomaticRecoveryWorkerError,
        match="Fresh fencing intent required",
    ):
        execute(data)

    assert snapshot(data) == before
    assert data["dispatch_calls"] == []

    assert_lock(data)
