import ast
import inspect
import textwrap
from unittest.mock import Mock, patch

import pytest

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)


def runtime():
    instance = object.__new__(PostgresWriteRuntime)
    instance._assert_runtime = Mock()
    instance._repository = Mock()
    instance._process_lock = Mock()
    return instance


def source(name):
    return textwrap.dedent(
        inspect.getsource(
            getattr(PostgresWriteRuntime, name)
        )
    )


def test_live_submission_still_blocked():
    instance = runtime()

    with patch(
        "app.services.postgres_live_writer.connect_writer"
    ) as writer:
        with pytest.raises(
            PermissionError,
            match="POSTGRES_LIVE_INTERLOCK_REQUIRED",
        ):
            instance.submit_live(request=object())

        writer.assert_not_called()

    instance._repository.reserve.assert_not_called()


def test_trusted_identity_still_blocked():
    instance = runtime()

    with pytest.raises(
        PermissionError,
        match="POSTGRES_TRUSTED_SYSTEM_IDENTIFIER_REQUIRED",
    ):
        instance._trusted_system_identifier(
            request=object(),
        )


def test_reservation_precedes_writer_connection():
    code = source("submit_live")

    assert (
        code.index("self.prepare_live_submission(")
        < code.index("connection = connect_writer(")
        < code.index("observation = _execute_writer_transaction(")
    )


def test_trusted_identity_precedes_reservation():
    code = source("submit_live")

    assert (
        code.index("self._trusted_system_identifier(")
        < code.index("self.prepare_live_submission(")
    )


def test_commit_persisted_before_journal():
    code = source("submit_live")

    assert (
        code.index("observation = _execute_writer_transaction(")
        < code.index("self._repository.record_commit(")
        < code.index("return self.record_committed_journal(")
    )


def test_writer_default_read_only():
    tree = ast.parse(source("submit_live"))

    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "connect_writer"
    ]

    assert len(calls) == 1

    assert any(
        kw.arg == "read_only"
        and isinstance(kw.value, ast.Constant)
        and kw.value.value is True
        for kw in calls[0].keywords
    )


def test_commit_uncertainty_requires_reconciliation():
    code = source("submit_live")

    assert "except BaseException:" in code
    assert "self._repository.mark_reconcile_required(" in code


def test_independent_verification_not_bypassed():
    code = source("submit_live")

    assert 'observation["write_verified"] is not False' in code
    assert 'observation["next_stage_authorized"] is not False' in code
    assert 'observation["retry_authorized"] is not False' in code
    assert 'observation["lock_release_authorized"] is not False' in code
