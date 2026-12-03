import ast
import inspect
import textwrap

import pytest

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)


def method_tree(name):
    return ast.parse(
        textwrap.dedent(
            inspect.getsource(
                getattr(PostgresWriteRuntime, name)
            )
        )
    )


def test_live_interlock_blocks(monkeypatch):
    runtime = object.__new__(
        PostgresWriteRuntime
    )

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        lambda: None,
    )

    with pytest.raises(
        PermissionError,
        match="POSTGRES_LIVE_INTERLOCK_REQUIRED",
    ):
        runtime.submit_live(request=None)


def test_live_transport_still_blocked(monkeypatch):
    from unittest.mock import Mock, patch

    runtime = object.__new__(PostgresWriteRuntime)

    monkeypatch.setattr(
        runtime,
        "_assert_live_interlock",
        Mock(),
    )

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        Mock(),
    )

    request = object()

    monkeypatch.setattr(
        runtime,
        "_assert_live_stage_context",
        Mock(return_value=request),
    )

    runtime._repository = Mock()

    with patch(
        "app.services.postgres_live_writer.connect_writer"
    ) as writer, patch(
        "app.services.postgres_live_identity.observe_live_primary_identity"
    ) as primary:
        with pytest.raises(
            PermissionError,
            match="POSTGRES_TRUSTED_SYSTEM_IDENTIFIER_REQUIRED",
        ):
            runtime.submit_live(request=request)

        writer.assert_not_called()
        primary.assert_not_called()

    runtime._repository.reserve.assert_not_called()


def test_reservation_blocked_before_db_access(
    monkeypatch,
):
    runtime = object.__new__(
        PostgresWriteRuntime
    )

    monkeypatch.setattr(
        runtime,
        "_assert_live_stage_context",
        lambda **kwargs: kwargs["request"],
    )

    def blocked(**kwargs):
        raise PermissionError(
            "Synthetic fencing blocked"
        )

    monkeypatch.setattr(
        runtime,
        "_assert_live_interlock",
        blocked,
    )

    with pytest.raises(
        PermissionError,
        match="Synthetic fencing blocked",
    ):
        runtime.prepare_live_submission(
            request=None,
            stage_service=None,
            dispatch=None,
        )


def test_interlock_precedes_reservation():
    calls = [
        node for node in ast.walk(
            method_tree("prepare_live_submission")
        )
        if isinstance(node, ast.Call)
    ]

    fencing = sorted(
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "self._assert_live_interlock"
    )

    reserve = [
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "self._repository.reserve"
    ]

    assert len(fencing) == 3
    assert len(reserve) == 1

    assert (
        fencing[0]
        < fencing[1]
        < reserve[0]
        < fencing[2]
    )


def test_dispatch_context_required():
    calls = {
        ast.unparse(node.func)
        for node in ast.walk(
            method_tree("_assert_live_stage_context")
        )
        if isinstance(node, ast.Call)
    }

    assert (
        "stage_service.assert_dispatch_context"
        in calls
    )

    assert (
        "stage_service._assert_active"
        in calls
    )

    assert (
        "self._process_lock.assert_owned"
        in calls
    )


def test_post_reservation_failure_reconciled():
    calls = {
        ast.unparse(node.func)
        for node in ast.walk(
            method_tree("prepare_live_submission")
        )
        if isinstance(node, ast.Call)
    }

    assert (
        "self._repository.mark_reconcile_required"
        in calls
    )


def test_no_live_sql_connection():
    from unittest.mock import Mock, patch

    runtime = object.__new__(PostgresWriteRuntime)
    runtime._assert_runtime = Mock()
    runtime._repository = Mock()

    with patch(
        "app.services.postgres_live_writer.connect_writer"
    ) as writer, patch(
        "app.services.postgres_live_identity.observe_live_primary_identity"
    ) as primary, patch(
        "app.services.postgres_live_write_execution._execute_writer_transaction"
    ) as transaction:
        with pytest.raises(
            PermissionError,
            match="POSTGRES_LIVE_INTERLOCK_REQUIRED",
        ):
            runtime.submit_live(request=None)

        writer.assert_not_called()
        primary.assert_not_called()
        transaction.assert_not_called()

    runtime._repository.reserve.assert_not_called()
