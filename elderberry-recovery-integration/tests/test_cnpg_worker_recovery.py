from pathlib import Path
from uuid import uuid4
import sqlite3

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.services.cnpg_stage_execution import (
    CNPGStageDecision,
)


@pytest.fixture
def worker(monkeypatch):
    instance = object.__new__(
        AutomaticRecoveryWorker
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    return instance


def test_cnpg_recovery_disabled(worker, monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "false",
    )

    with pytest.raises(
        RuntimeError,
        match="Automatic recovery disabled",
    ):
        worker.recover_cnpg_submission(
            operation_id=str(uuid4()),
        )


@pytest.mark.parametrize("operation_id", [
    None,
    "",
    "invalid",
    "00000000-0000-0000-0000-000000000000",
])
def test_cnpg_invalid_operation(worker, operation_id):
    with pytest.raises(ValueError):
        worker.recover_cnpg_submission(
            operation_id=operation_id,
        )


def test_cnpg_recovery_lock_required(worker):
    class RejectedLock:
        def assert_owned(self):
            raise RuntimeError("Lock not owned")

    worker._connection = None
    worker._process_lock = RejectedLock()

    with pytest.raises(
        RuntimeError,
        match="Lock not owned",
    ):
        worker.recover_cnpg_submission(
            operation_id=str(uuid4()),
        )


def test_cnpg_recovery_in_memory_rejected(worker):
    class TestLock:
        def assert_owned(self):
            pass

    connection = sqlite3.connect(":memory:")
    connection.execute("PRAGMA foreign_keys=ON")

    worker._connection = connection
    worker._process_lock = TestLock()

    try:
        with pytest.raises(Exception):
            worker.recover_cnpg_submission(
                operation_id=str(uuid4()),
            )
    finally:
        connection.close()


def test_cnpg_recovery_no_authority():
    result = CNPGStageDecision(
        reason="CNPG_INTERRUPTED_SUBMISSION",
        hold_recorded=True,
        reconcile_required=True,
    )

    assert not result.retry_authorized
    assert not result.promotion_authorized
    assert not result.next_stage_authorized
    assert not result.lock_release_authorized
    assert not result.verification_candidate
