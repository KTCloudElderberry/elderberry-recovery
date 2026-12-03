import sqlite3

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)


def test_followup_disabled_before_context_access(
    monkeypatch,
):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "false",
    )

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    with pytest.raises(
        PermissionError,
        match="Automatic recovery disabled",
    ):
        worker.prepare_followup_stage(
            request=None,
            stage_service=None,
            safety_service=None,
            authorization=None,
        )


def test_followup_missing_policy_blocks(
    monkeypatch,
):
    monkeypatch.delenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        raising=False,
    )

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    with pytest.raises(PermissionError):
        worker.prepare_followup_stage(
            request=None,
            stage_service=None,
            safety_service=None,
            authorization=None,
        )


def test_followup_memory_database_blocked(
    monkeypatch,
):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    from app.core.recovery_runtime_database import (
        RuntimeDatabaseError,
    )

    class TestLock:
        def assert_owned(self):
            pass

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    connection = sqlite3.connect(":memory:")

    try:
        worker._connection = connection
        worker._process_lock = TestLock()

        with pytest.raises(RuntimeDatabaseError):
            worker.prepare_followup_stage(
                request=None,
                stage_service=None,
                safety_service=None,
                authorization=None,
            )

        assert not connection.in_transaction

    finally:
        connection.close()
