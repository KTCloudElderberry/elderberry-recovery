from unittest.mock import Mock, patch

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)


def setup_worker(monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED", "true"
    )
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED", "true"
    )

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    worker._process_lock = Mock(
        spec_set=["assert_owned"]
    )

    return worker


@pytest.mark.parametrize(
    "action,method",
    [
        (
            "PREPARE_STAGE",
            "dispatch_live_followup_stage",
        ),
        (
            "INDEPENDENT_VERIFICATION_REQUIRED",
            "verify_live_followup_stage",
        ),
        (
            "NEXT_STAGE_REVIEW_REQUIRED",
            "advance_verified_live_stage",
        ),
        (
            "FINALIZATION_REVIEW_REQUIRED",
            "advance_verified_live_stage",
        ),
        (
            "HOLD_REVIEW_REQUIRED",
            "hold_live_followup_stage",
        ),
    ],
)
def test_cycle_routes_one_action(
    monkeypatch, action, method
):
    worker = setup_worker(monkeypatch)

    request = object()
    service = object()
    expected = object()

    route = {
        "operation_id": "test-operation",
        "stage": "POSTGRES_WRITE",
        "action": action,
    }

    with (
        patch.object(
            worker,
            "_resolve_live_recovery_stage",
            return_value=route,
        ),
        patch.object(
            worker,
            method,
            return_value=expected,
        ) as handler,
    ):
        result = worker.run_live_stage_cycle(
            request=request,
            stage_service=service,
        )

    handler.assert_called_once()

    assert handler.call_args.kwargs["request"] is request
    assert (
        handler.call_args.kwargs["stage_service"]
        is service
    )

    assert result["result"] is expected
    assert result["processed_action"] == action
    assert result["automatic_retry_authorized"] is False


def test_disabled_cycle(monkeypatch):
    worker = setup_worker(monkeypatch)

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED", "false"
    )

    with patch.object(
        worker,
        "_resolve_live_recovery_stage",
    ) as resolve:
        with pytest.raises(
            PermissionError,
            match="LIVE_RECOVERY_EXECUTION_DISABLED",
        ):
            worker.run_live_stage_cycle(
                request=None,
                stage_service=None,
            )

        resolve.assert_not_called()


def test_unknown_action(monkeypatch):
    worker = setup_worker(monkeypatch)

    with patch.object(
        worker,
        "_resolve_live_recovery_stage",
        return_value={"action": "UNKNOWN"},
    ):
        with pytest.raises(
            RuntimeError,
            match="UNKNOWN_LIVE_STAGE_ACTION",
        ):
            worker.run_live_stage_cycle(
                request=None,
                stage_service=None,
            )


def test_execution_failure_is_not_retried(monkeypatch):
    worker = setup_worker(monkeypatch)

    route = {
        "operation_id": "test-operation",
        "stage": "CNPG_PROMOTION",
        "action": "PREPARE_STAGE",
    }

    with (
        patch.object(
            worker,
            "_resolve_live_recovery_stage",
            return_value=route,
        ),
        patch.object(
            worker,
            "dispatch_live_followup_stage",
            side_effect=RuntimeError(
                "Uncertain execution"
            ),
        ) as dispatch,
        patch.object(
            worker,
            "advance_verified_live_stage",
        ) as advance,
    ):
        with pytest.raises(
            RuntimeError,
            match="Uncertain execution",
        ):
            worker.run_live_stage_cycle(
                request=None,
                stage_service=None,
            )

        dispatch.assert_called_once()
        advance.assert_not_called()
