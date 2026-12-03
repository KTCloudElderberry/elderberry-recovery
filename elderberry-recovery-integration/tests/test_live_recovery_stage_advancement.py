
from test_external_service_safety import service_scenario
from test_multistage_atomic_advancement import scenario, dns_updated
from test_external_service_verification_model import service_target
from test_cloudflare_dns_executor import updated
from test_cloudflare_dns_verifier import observation

from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)
from app.services.recovery_stage_execution import (
    STAGE_ORDER,
)
from app.models.recovery_execution_journal import (
    JournalStatus,
)
from app.models.recovery import RecoveryStatus


def setup_context(monkeypatch, index):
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

    operations = [
        SimpleNamespace(
            stage=stage,
            operation_id=f"operation-{i}",
            event_id="test-event",
            incident_id="test-incident",
            attempt_id="test-attempt",
            lock_acquired_at="test-lock",
            predecessor_operation_ids=tuple(
                f"operation-{j}" for j in range(i)
            ),
        )
        for i, stage in enumerate(STAGE_ORDER)
    ]

    operation = operations[index]

    successor = (
        operations[index + 1]
        if index < 4 else None
    )

    history = tuple(
        SimpleNamespace(
            operation=item,
            status=JournalStatus.VERIFIED,
            revision=3,
        )
        for item in operations[:index + 1]
    )

    service._operation.side_effect = lambda r: r
    service._history.return_value = history

    if successor is not None:
        service.record_intent.return_value = (
            SimpleNamespace(
                operation=successor,
                status=JournalStatus.INTENT_RECORDED,
                revision=0,
            )
        )

    route = {
        "journal_status": "VERIFIED",
        "stage": operation.stage.value,
        "operation_id": operation.operation_id,
    }

    return worker, service, operation, successor, route


@pytest.mark.parametrize("index", range(5))
def test_verified_advancement(monkeypatch, index, service_scenario):
    worker, service, operation, successor, route = (
        setup_context(monkeypatch, index)
    )

    targets = {
        0: RecoveryStatus.RECOVERING,
        3: RecoveryStatus.VERIFYING,
        4: RecoveryStatus.COMPLETED,
    }

    if index in targets:
        service._states.transition_owned.return_value = (
            SimpleNamespace(status=targets[index])
        )

    if index in (0, 3):
        successor.model_dump_json = Mock(
            return_value='{"synthetic":true}'
        )

        def atomic_transition(**kwargs):
            service._repository.get_latest.return_value = (
                kwargs["successor_entry"]
            )
            return SimpleNamespace(
                status=targets[index]
            )

        service._states.transition_owned.side_effect = (
            atomic_transition
        )

    config = None

    if index == 4:
        config = service_scenario["config"]
        operation.target = config.target

    with (
        patch(
            "app.services.recovery_execution_journal."
            "restore_journal_request",
            return_value=successor,
        ) as restore_request,
        patch(
            "app.models.recovery_execution_journal."
            "JournalEntry",
            side_effect=lambda **kwargs: (
                SimpleNamespace(**kwargs)
            ),
        ) as journal_entry,
        patch.object(
            worker,
            "_resolve_live_recovery_stage",
            return_value=route,
        ),
        patch.object(
            worker,
            "_assert_external_service_live_interlock",
        ),
    ):
        result = worker.advance_verified_live_stage(
            request=operation,
            stage_service=service,
            next_request=successor,
                     external_safety_config=config,
        )

    if index in targets:
        service._states.transition_owned.assert_called_once()

        assert (
            service._states.transition_owned
            .call_args.kwargs["new_status"]
            is targets[index]
        )
    else:
        service._states.transition_owned.assert_not_called()

    if index == 4:
        service.record_intent.assert_not_called()
        restore_request.assert_not_called()
        journal_entry.assert_not_called()

        assert result["completed"] is True
        assert result["next_intent"] is None

    elif index in (0, 3):
        service.record_intent.assert_not_called()

        successor.model_dump_json.assert_called_once_with()

        restore_request.assert_called_once_with(
            operation=successor,
            request_json='{"synthetic":true}',
        )

        journal_entry.assert_called_once()

        kwargs = (
            service._states.transition_owned
            .call_args.kwargs
        )

        entry = kwargs["successor_entry"]

        assert entry.operation is successor
        assert entry.status is JournalStatus.INTENT_RECORDED
        assert entry.revision == 0

        assert kwargs["successor_request_json"] == (
            '{"synthetic":true}'
        )

        service._repository.get_latest.assert_called_once_with(
            successor.operation_id
        )

        assert result["next_intent"] is entry
        assert result["completed"] is False

    else:
        service.record_intent.assert_called_once_with(
            request=successor
        )

        restore_request.assert_not_called()
        journal_entry.assert_not_called()

        assert result["next_intent"] is (
            service.record_intent.return_value
        )

        assert result["completed"] is False

    assert result["retry_authorized"] is False


@pytest.mark.parametrize("index", range(5))
def test_fencing_blocks_advancement(monkeypatch, index, service_scenario):
    worker, service, operation, successor, route = (
        setup_context(monkeypatch, index)
    )

    config = None

    if index == 4:
        config = service_scenario["config"]
        operation.target = config.target

    with patch.object(
        worker,
        "_resolve_live_recovery_stage",
        return_value=route,
    ):
        with pytest.raises(
            PermissionError,
            match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
        ):
            worker.advance_verified_live_stage(
                request=operation,
                stage_service=service,
                next_request=successor,
                external_safety_config=config,
            )

    service._states.transition_owned.assert_not_called()
    service.record_intent.assert_not_called()


def test_unverified_history_blocks_completion(monkeypatch):
    worker, service, operation, successor, route = (
        setup_context(monkeypatch, 4)
    )

    service._history.return_value[0].status = (
        JournalStatus.RESULT_RECORDED
    )

    with patch.object(
        worker,
        "_resolve_live_recovery_stage",
        return_value=route,
    ):
        with pytest.raises(
            RuntimeError,
            match="LIVE_VERIFIED_HISTORY_MISMATCH",
        ):
            worker.advance_verified_live_stage(
                request=operation,
                stage_service=service,
            )

    service._states.transition_owned.assert_not_called()


def test_wrong_successor_blocks_advancement(monkeypatch):
    worker, service, operation, successor, route = (
        setup_context(monkeypatch, 0)
    )

    successor.incident_id = "different-incident"

    with patch.object(
        worker,
        "_resolve_live_recovery_stage",
        return_value=route,
    ):
        with pytest.raises(
            PermissionError,
            match="LIVE_SUCCESSOR_CONTEXT_MISMATCH",
        ):
            worker.advance_verified_live_stage(
                request=operation,
                stage_service=service,
                next_request=successor,
            )

    service._states.transition_owned.assert_not_called()
    service.record_intent.assert_not_called()
