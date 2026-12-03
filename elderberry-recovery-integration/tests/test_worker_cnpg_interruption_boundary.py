import ast
import inspect
import textwrap

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)


def method_tree():
    return ast.parse(
        textwrap.dedent(
            inspect.getsource(
                AutomaticRecoveryWorker.execute_cnpg_stage
            )
        )
    )


def test_preparation_inside_exception_boundary():
    tree = method_tree()

    boundaries = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Try)
    ]

    assert len(boundaries) == 1

    calls = [
        node for node in ast.walk(boundaries[0])
        if isinstance(node, ast.Call)
    ]

    assert any(
        ast.unparse(node.func)
        == "self.prepare_followup_stage"
        for node in calls
    )


def test_interruption_requires_unfinished_dispatch():
    tree = method_tree()

    matches = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.If)
        and any(
            isinstance(child, ast.Call)
            and ast.unparse(child.func)
                == "stage_service.interrupt_stage"
            for child in ast.walk(node)
        )
    ]

    assert len(matches) == 1

    states = {
        node.value
        for node in ast.walk(matches[0].test)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
    }

    assert states == {
        "DISPATCHING",
        "RESULT_RECORDED",
        "RECONCILE_REQUIRED",
    }


def test_fencing_remains_before_preparation():
    tree = method_tree()

    positions = {
        ast.unparse(node.func): node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
    }

    assert (
        positions[
            "backend._assert_persistent_fencing_interlock"
        ]
        < positions["self.prepare_followup_stage"]
        < positions["backend.submit"]
    )
