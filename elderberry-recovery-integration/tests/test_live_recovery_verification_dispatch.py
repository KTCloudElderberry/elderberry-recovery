from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)
from app.models.recovery_execution_journal import (
    JournalStatus,
)


def setup_context(monkeypatch, stage):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED", "true"
    )
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED", "true"
    )

    worker = object.__new__(AutomaticRecoveryWorker)
    worker._process_lock = Mock(
        spec_set=["assert_owned"]
    )

    service = Mock()

    operation = SimpleNamespace(
        operation_id="test-operation",
        stage=SimpleNamespace(value=stage),
    )

    service._operation.return_value = operation

    service._history.return_value = (
        SimpleNamespace(
            operation=operation,
            status=JournalStatus.VERIFIED,
            revision=3,
        ),
    )

    route = {
        "stage": stage,
        "operation_id": "test-operation",
        "action": "INDEPENDENT_VERIFICATION_REQUIRED",
        "journal_status": "RESULT_RECORDED",
    }

    return worker, service, route


@pytest.mark.parametrize(
    "stage,method",
    [
        ("POSTGRES_WRITE", "verify_postgres_stage"),
        ("CLOUDFLARE_DNS", "verify_cloudflare_stage"),
    ],
)
def test_verification_dispatch(
    monkeypatch, stage, method
):
    worker, service, route = setup_context(
        monkeypatch, stage
    )

    request = object()
    verifier = object()
    execution = object()
    expected = object()

    with (
        patch.object(
            worker,
            "_resolve_live_recovery_stage",
            return_value=route,
        ),
        patch.object(
            worker, method,
            return_value=expected,
        ) as verify,
    ):
        result = worker.verify_live_followup_stage(
            request=request,
            stage_service=service,
            verifier=verifier,
            execution=execution,
            expected_system_identifier="123456789",
        )

    assert result is expected

    if stage == "POSTGRES_WRITE":
        verify.assert_called_once_with(
            request=request,
            stage_service=service,
            verifier=verifier,
            expected_system_identifier="123456789",
        )
    else:
        verify.assert_called_once_with(
            request=request,
            stage_service=service,
            execution=execution,
            verifier=verifier,
        )

    service._assert_active.assert_called_once()


def test_unverified_journal_rejected(monkeypatch):
    worker, service, route = setup_context(
        monkeypatch, "POSTGRES_WRITE"
    )

    service._history.return_value[-1].status = (
        JournalStatus.RESULT_RECORDED
    )

    with (
        patch.object(
            worker,
            "_resolve_live_recovery_stage",
            return_value=route,
        ),
        patch.object(
            worker, "verify_postgres_stage"
        ),
    ):
        with pytest.raises(
            RuntimeError,
            match="NOT_DURABLY_CONFIRMED",
        ):
            worker.verify_live_followup_stage(
                request=None,
                stage_service=service,
                verifier=None,
            )



def test_cnpg_verification_dispatch(monkeypatch):
    worker, service, route = setup_context(
        monkeypatch, "CNPG_PROMOTION"
    )

    worker._connection = object()

    request = object()
    verifier = object()
    expected = object()

    with (
        patch.object(
            worker,
            "_resolve_live_recovery_stage",
            return_value=route,
        ),
        patch(
            "app.services.cnpg_runtime_backend."
            "CNPGRuntimeBackend",
            autospec=True,
        ) as backend,
    ):
        backend.return_value.verify_submission.return_value = (
            expected
        )

        result = worker.verify_live_followup_stage(
            request=request,
            stage_service=service,
            verifier=verifier,
        )

    backend.assert_called_once_with(
        connection=worker._connection,
        process_lock=worker._process_lock,
    )

    backend.return_value.verify_submission.assert_called_once_with(
        request=request,
        stage_service=service,
        verifier=verifier,
    )

    assert result is expected
    service._assert_active.assert_called_once()




@pytest.mark.parametrize(
    "status",
    [
        "INTENT_RECORDED",
        "DISPATCHING",
        "RESULT_RECORDED",
        "RECONCILE_REQUIRED",
        "HOLD",
    ],
)
def test_hold_handler(monkeypatch, status):
    worker, service, route = setup_context(
        monkeypatch, "POSTGRES_WRITE"
    )

    route["journal_status"] = status
    request = object()

    with patch.object(
        worker,
        "_resolve_live_recovery_stage",
        return_value=route,
    ):
        result = worker.hold_live_followup_stage(
            request=request,
            stage_service=service,
        )

    service.interrupt_stage.assert_called_once_with(
        request=request,
        reason="LIVE_STAGE_INTERRUPTED_REVIEW_REQUIRED",
    )

    assert result["state"] is (
        service.interrupt_stage.return_value
    )

    for key in (
        "retry_authorized",
        "next_stage_authorized",
        "finalization_authorized",
        "lock_release_authorized",
    ):
        assert result[key] is False


def test_verified_stage_cannot_hold(monkeypatch):
    worker, service, route = setup_context(
        monkeypatch, "POSTGRES_WRITE"
    )

    route["journal_status"] = "VERIFIED"

    with patch.object(
        worker,
        "_resolve_live_recovery_stage",
        return_value=route,
    ):
        with pytest.raises(
            PermissionError,
            match="VERIFIED_STAGE_CANNOT_BE_INTERRUPTED",
        ):
            worker.hold_live_followup_stage(
                request=None,
                stage_service=service,
            )

    service.interrupt_stage.assert_not_called()
