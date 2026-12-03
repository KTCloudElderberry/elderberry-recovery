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
from app.models.recovery_execution_journal import (
    JournalStatus,
)


def make_context(index, status):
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

    entry = SimpleNamespace(
        operation=operation,
        status=status,
    )

    return worker, service, operation, entry


@pytest.mark.parametrize("index", range(5))
@pytest.mark.parametrize(
    "status,expected",
    [
        (JournalStatus.INTENT_RECORDED, "PREPARE_STAGE"),
        (
            JournalStatus.RESULT_RECORDED,
            "INDEPENDENT_VERIFICATION_REQUIRED",
        ),
        (
            JournalStatus.DISPATCHING,
            "HOLD_REVIEW_REQUIRED",
        ),
        (
            JournalStatus.RECONCILE_REQUIRED,
            "HOLD_REVIEW_REQUIRED",
        ),
        (
            JournalStatus.HOLD,
            "HOLD_REVIEW_REQUIRED",
        ),
        (
            JournalStatus.VERIFIED,
            "VERIFIED",
        ),
    ],
)
def test_stage_routing(index, status, expected):
    worker, service, operation, entry = make_context(
        index, status
    )

    request = object()

    with (
        patch.object(
            RecoveryStageExecutionService,
            "_operation",
            return_value=operation,
        ),
        patch.object(
            RecoveryStageExecutionService,
            "_history",
            return_value=(entry,),
        ) as history,
        patch.object(
            RecoveryStageExecutionService,
            "_assert_active",
        ) as active,
    ):
        result = worker._resolve_live_recovery_stage(
            stage_service=service,
            request=request,
        )

    history.assert_called_once_with(
        operation,
        include_current=True,
    )

    active.assert_called_once_with(
        operation, (entry,)
    )

    if status is JournalStatus.VERIFIED:
        expected = (
            "FINALIZATION_REVIEW_REQUIRED"
            if index == 4
            else "NEXT_STAGE_REVIEW_REQUIRED"
        )

    assert result["action"] == expected
    assert result["stage"] == STAGE_ORDER[index].value

    expected_next = (
        STAGE_ORDER[index + 1].value
        if status is JournalStatus.VERIFIED and index < 4
        else None
    )

    assert result["next_stage"] == expected_next

    for key in (
        "execution_authorized",
        "next_stage_authorized",
        "finalization_authorized",
        "retry_authorized",
        "lock_release_authorized",
    ):
        assert result[key] is False


def test_context_mismatch_blocks_routing():
    worker, service, _, _ = make_context(
        0, JournalStatus.INTENT_RECORDED
    )

    service._connection = object()

    with pytest.raises(
        PermissionError,
        match="Recovery execution context mismatch",
    ):
        worker._resolve_live_recovery_stage(
            stage_service=service,
            request=None,
        )


def test_invalid_history_blocks_routing():
    worker, service, operation, _ = make_context(
        1, JournalStatus.INTENT_RECORDED
    )

    with (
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
            RecoveryStageExecutionService,
            "_assert_active",
        ) as active,
    ):
        with pytest.raises(
            RuntimeError,
            match="Unverified predecessor",
        ):
            worker._resolve_live_recovery_stage(
                stage_service=service,
                request=None,
            )

        active.assert_not_called()
