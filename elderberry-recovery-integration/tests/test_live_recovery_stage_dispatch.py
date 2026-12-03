from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)
from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
    STAGE_ORDER,
)


def make_context(index):
    worker = object.__new__(AutomaticRecoveryWorker)
    worker._connection = object()
    worker._process_lock = Mock(
        spec_set=["assert_owned"]
    )

    service = object.__new__(
        RecoveryStageExecutionService
    )
    service._connection = worker._connection
    service._process_lock = worker._process_lock

    operation = SimpleNamespace(
        stage=STAGE_ORDER[index],
        operation_id="test-operation",
    )

    route = {
        "stage": operation.stage.value,
        "operation_id": operation.operation_id,
        "action": "PREPARE_STAGE",
    }

    return worker, service, operation, route


def enable_test_execution(monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED", "true"
    )
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED", "true"
    )


@pytest.mark.parametrize(
    "index,method",
    [
        (1, "execute_cnpg_stage"),
        (2, "execute_postgres_stage"),
        (3, "execute_cloudflare_stage"),
        (4, "execute_external_service_verified_session"),
    ],
)
def test_dispatch_stage(
    monkeypatch, index, method
):
    enable_test_execution(monkeypatch)

    worker, service, operation, route = make_context(index)

    request = object()
    safety = object()
    authorization = object()
    probe = object()
    expected = object()

    with (
        patch.object(
            worker,
            "_resolve_live_recovery_stage",
            return_value=route,
        ),
        patch.object(
            RecoveryStageExecutionService,
            "_operation",
            return_value=operation,
        ),
        patch.object(
            RecoveryStageExecutionService,
            "_history",
            return_value=(),
        ) as history,
        patch.object(
            RecoveryStageExecutionService,
            "_assert_active",
        ) as active,
        patch.object(
            worker,
            method,
            return_value=expected,
        ) as execute,
    ):
        result = worker.dispatch_live_followup_stage(
            request=request,
            stage_service=service,
            safety_service=safety,
            authorization=authorization,
            probe=probe,
        )

    assert result is expected

    history.assert_called_once_with(
        operation, include_current=True
    )
    active.assert_called_once_with(operation, ())

    if index == 4:
        execute.assert_called_once_with(
            request=request,
            authorization=authorization,
            probe=probe,
        )
    else:
        execute.assert_called_once_with(
            request=request,
            stage_service=service,
            safety_service=safety,
            authorization=authorization,
        )


@pytest.mark.parametrize("action", [
    "INDEPENDENT_VERIFICATION_REQUIRED",
    "NEXT_STAGE_REVIEW_REQUIRED",
    "FINALIZATION_REVIEW_REQUIRED",
    "HOLD_REVIEW_REQUIRED",
])
def test_existing_operation_not_redispatched(
    monkeypatch, action
):
    enable_test_execution(monkeypatch)

    worker, service, operation, route = make_context(1)
    route["action"] = action

    with (
        patch.object(
            worker,
            "_resolve_live_recovery_stage",
            return_value=route,
        ),
        patch.object(
            worker, "execute_cnpg_stage"
        ) as execute,
    ):
        with pytest.raises(
            PermissionError,
            match="LIVE_STAGE_NOT_FRESH_INTENT",
        ):
            worker.dispatch_live_followup_stage(
                request=None,
                stage_service=service,
                safety_service=None,
                authorization=None,
            )

        execute.assert_not_called()


def test_disabled_execution(monkeypatch):
    worker, service, _, _ = make_context(1)

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED", "false"
    )

    with patch.object(
        worker, "_resolve_live_recovery_stage"
    ) as resolve:
        with pytest.raises(
            PermissionError,
            match="LIVE_RECOVERY_EXECUTION_DISABLED",
        ):
            worker.dispatch_live_followup_stage(
                request=None,
                stage_service=service,
                safety_service=None,
                authorization=None,
            )

        resolve.assert_not_called()


def test_history_failure_blocks_dispatch(monkeypatch):
    enable_test_execution(monkeypatch)

    worker, service, operation, route = make_context(1)

    with (
        patch.object(
            worker,
            "_resolve_live_recovery_stage",
            return_value=route,
        ),
        patch.object(
            RecoveryStageExecutionService,
            "_operation",
            return_value=operation,
        ),
        patch.object(
            RecoveryStageExecutionService,
            "_history",
            side_effect=RuntimeError(
                "Unverified predecessor"
            ),
        ),
        patch.object(
            worker, "execute_cnpg_stage"
        ) as execute,
    ):
        with pytest.raises(
            RuntimeError,
            match="Unverified predecessor",
        ):
            worker.dispatch_live_followup_stage(
                request=None,
                stage_service=service,
                safety_service=None,
                authorization=None,
            )

        execute.assert_not_called()
