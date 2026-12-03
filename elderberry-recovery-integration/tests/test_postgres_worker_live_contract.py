import ast
import inspect

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)
from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)


def test_worker_methods_available():
    assert callable(
        AutomaticRecoveryWorker.execute_postgres_stage
    )
    assert callable(
        AutomaticRecoveryWorker.verify_postgres_stage
    )


def test_interlock_precedes_dispatch():
    source = inspect.getsource(
        AutomaticRecoveryWorker.execute_postgres_stage
    )

    assert source.index(
        "backend._assert_live_interlock"
    ) < source.index(
        "self.prepare_followup_stage"
    ) < source.index(
        "backend.submit_live"
    )


def test_execution_requires_durable_result():
    source = inspect.getsource(
        AutomaticRecoveryWorker.execute_postgres_stage
    )

    assert "journal_result_persisted" in source
    assert "independent_verification_required" in source
    assert "POSTGRES_INDEPENDENT_VERIFICATION_REQUIRED" in source


def test_uncertain_execution_interrupts_stage():
    source = inspect.getsource(
        AutomaticRecoveryWorker.execute_postgres_stage
    )

    assert "DISPATCHING" in source
    assert "RESULT_RECORDED" in source
    assert "RECONCILE_REQUIRED" in source
    assert "stage_service.interrupt_stage" in source
    assert "POSTGRES_WRITE" in source


def test_verification_uses_independent_backend():
    source = inspect.getsource(
        AutomaticRecoveryWorker.verify_postgres_stage
    )

    assert "backend.verify_submission" in source
    assert 'entry.status.value != "VERIFIED"' in source
    assert "entry.revision != 3" in source
    assert '"next_stage_authorized": False' in source


def test_no_direct_infrastructure_mutation():
    for method in (
        AutomaticRecoveryWorker.execute_postgres_stage,
        AutomaticRecoveryWorker.verify_postgres_stage,
    ):
        source = inspect.getsource(method)

        assert "psycopg.connect" not in source
        assert "cursor.execute" not in source
        assert "connection.commit" not in source


def test_persistent_interlock_remains_fail_closed():
    import pytest
    from unittest.mock import patch

    runtime = object.__new__(PostgresWriteRuntime)

    with patch.object(
        PostgresWriteRuntime,
        "_assert_runtime",
        autospec=True,
    ) as runtime_check:
        with pytest.raises(
            PermissionError,
            match="^POSTGRES_LIVE_INTERLOCK_REQUIRED$",
        ):
            runtime._assert_live_interlock(
                request=None,
            )

        runtime_check.assert_called_once_with(runtime)

