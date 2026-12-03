import ast
import inspect
import textwrap

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)


@pytest.mark.parametrize(
    "recovery,execution,reason",
    [
        ("false", "false", "Automatic recovery disabled"),
        ("false", "true", "Automatic recovery disabled"),
        ("true", "false", "Automatic execution disabled"),
        ("true", "", "Automatic execution disabled"),
    ],
)
def test_policy_blocks(
    monkeypatch,
    recovery,
    execution,
    reason,
):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        recovery,
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        execution,
    )

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    with pytest.raises(
        PermissionError,
        match=reason,
    ):
        worker.execute_cnpg_stage(
            request=None,
            stage_service=None,
            safety_service=None,
            authorization=None,
        )


def test_invalid_request_blocks(monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    with pytest.raises(
        ValueError,
        match="Invalid promotion request",
    ):
        worker.execute_cnpg_stage(
            request=None,
            stage_service=None,
            safety_service=None,
            authorization=None,
        )


def test_fencing_precedes_dispatch_and_submission():
    tree = ast.parse(
        textwrap.dedent(
            inspect.getsource(
                AutomaticRecoveryWorker.execute_cnpg_stage
            )
        )
    )

    calls = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call)
    ]

    def position(name):
        matches = [
            node.lineno for node in calls
            if ast.unparse(node.func) == name
        ]

        assert len(matches) == 1

        return matches[0]

    assert (
        position(
            "backend._assert_persistent_fencing_interlock"
        )
        < position("self.prepare_followup_stage")
        < position("backend.submit")
    )


def test_worker_does_not_directly_patch():
    source = inspect.getsource(
        AutomaticRecoveryWorker.execute_cnpg_stage
    )

    assert "call_api(" not in source
    assert "patch_namespaced_custom_object(" not in source
    assert "record_verification(" not in source
