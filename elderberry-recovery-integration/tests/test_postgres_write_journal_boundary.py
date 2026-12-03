import inspect
from unittest.mock import MagicMock

import pytest

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)


def runtime_for_test():
    runtime = object.__new__(
        PostgresWriteRuntime
    )

    runtime._repository = MagicMock()
    runtime._process_lock = MagicMock()

    return runtime


def test_commit_journal_blocked_before_receipt(
    monkeypatch,
):
    runtime = runtime_for_test()

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        lambda: None,
    )

    monkeypatch.setattr(
        runtime,
        "_assert_live_stage_context",
        lambda **kwargs: kwargs["request"],
    )

    with pytest.raises(
        PermissionError,
        match="POSTGRES_LIVE_INTERLOCK_REQUIRED",
    ):
        runtime.record_committed_journal(
            request=None,
            stage_service=None,
            dispatch=None,
        )

    runtime._repository.load.assert_not_called()


@pytest.mark.parametrize(
    "state",
    [
        "SUBMISSION_STARTED",
        "RECONCILE_REQUIRED",
        "COMMIT_RECORDED",
    ],
)
def test_invalid_receipt_blocks_journal(
    monkeypatch,
    state,
):
    runtime = runtime_for_test()

    monkeypatch.setattr(
        runtime,
        "_assert_live_stage_context",
        lambda **kwargs: kwargs["request"],
    )

    monkeypatch.setattr(
        runtime,
        "_assert_live_interlock",
        lambda **kwargs: None,
    )

    runtime._repository.load.return_value = (
        state,
        None,
    )

    stage_service = MagicMock()

    with pytest.raises(
        PermissionError,
        match="Durable PostgreSQL commit evidence required",
    ):
        runtime.record_committed_journal(
            request=None,
            stage_service=stage_service,
            dispatch=None,
        )

    stage_service._journal.record_result.assert_not_called()


def test_readback_requires_interlock(
    monkeypatch,
):
    runtime = runtime_for_test()

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        lambda: None,
    )

    monkeypatch.setattr(
        "app.services.postgres_write_runtime.validate_probe_request",
        lambda request: request,
    )

    with pytest.raises(
        PermissionError,
        match="POSTGRES_LIVE_INTERLOCK_REQUIRED",
    ):
        runtime.collect_independent_readback(
            request=None,
            expected_system_identifier="123456789",
        )

    runtime._repository.load.assert_not_called()


def test_readback_requires_committed_receipt(
    monkeypatch,
):
    runtime = runtime_for_test()

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        lambda: None,
    )

    monkeypatch.setattr(
        runtime,
        "_assert_live_interlock",
        lambda **kwargs: None,
    )

    monkeypatch.setattr(
        "app.services.postgres_write_runtime.validate_probe_request",
        lambda request: request,
    )

    runtime._repository.load.return_value = (
        "RECONCILE_REQUIRED",
        None,
    )

    observer = MagicMock()

    monkeypatch.setattr(
        "app.services.postgres_live_readback.observe_live_write_readback",
        observer,
    )

    with pytest.raises(
        PermissionError,
        match="Committed PostgreSQL receipt required",
    ):
        runtime.collect_independent_readback(
            request=None,
            expected_system_identifier="123456789",
        )

    observer.assert_not_called()


def test_commit_journal_does_not_advance_stage():
    source = inspect.getsource(
        PostgresWriteRuntime.record_committed_journal
    )

    assert "record_verification(" not in source
    assert '"next_stage_authorized": False' in source
    assert '"retry_authorized": False' in source
    assert '"lock_release_authorized": False' in source


def test_readback_does_not_create_verified_journal():
    source = inspect.getsource(
        PostgresWriteRuntime.collect_independent_readback
    )

    assert "record_verification(" not in source
    assert "record_result(" not in source
